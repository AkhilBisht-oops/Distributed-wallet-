
import type {
  FastifyPluginAsync,
  preHandlerHookHandler,
  FastifyReply,
  FastifyRequest,
} from "fastify";
import {
  Prisma,
  type PrismaClient,
  type TransactionType,
} from "@prisma/client";
import { createHash } from "node:crypto";
import { z } from "zod";

type Options = { prisma: PrismaClient };

const amountSchema = z.string().regex(
  /^[1-9]\d{0,17}$/,
  "amountPaise must be a positive integer string",
);

const depositSchema = z.object({
  walletId: z.string().uuid(),
  amountPaise: amountSchema,
}).strict();

const withdrawalSchema = depositSchema;

const transferSchema = z.object({
  sourceWalletId: z.string().uuid(),
  destinationWalletId: z.string().uuid(),
  amountPaise: amountSchema,
}).strict();

type Input = {
  walletId?: string;
  sourceWalletId?: string;
  destinationWalletId?: string;
  amountPaise: string;
};

export const transactionRoutes: FastifyPluginAsync<Options> =
  async (app, { prisma }) => {
    const authenticate: preHandlerHookHandler =
      async (request, reply) => {
        try {
          await request.jwtVerify();
        } catch {
          return reply.code(401).send({
            error: "Unauthorized",
            message: "Missing or invalid access token",
          });
        }
      };

    async function execute(
      request: FastifyRequest,
      reply: FastifyReply,
      type: TransactionType,
      input: Input,
    ) {
      const { sub: userId } = request.user as { sub: string };
      const key = request.headers["idempotency-key"];

      if (
        typeof key !== "string" ||
        key.length < 8 ||
        key.length > 128
      ) {
        return reply.code(400).send({
          error: "ValidationError",
          message: "Provide an Idempotency-Key header (8–128 characters)",
        });
      }

      if (
        type === "TRANSFER" &&
        input.sourceWalletId === input.destinationWalletId
      ) {
        return reply.code(400).send({
          error: "ValidationError",
          message: "Source and destination wallets must be different",
        });
      }

      const amount = BigInt(input.amountPaise);

      const canonicalRequest = JSON.stringify({
        type,
        walletId: input.walletId ?? null,
        sourceWalletId: input.sourceWalletId ?? null,
        destinationWalletId: input.destinationWalletId ?? null,
        amountPaise: input.amountPaise,
      });

      const requestHash = createHash("sha256")
        .update(canonicalRequest)
        .digest("hex");

      try {
        const result = await prisma.$transaction(async (tx) => {
          const existing = await tx.transaction.findUnique({
            where: {
              userId_idempotencyKey: {
                userId,
                idempotencyKey: key,
              },
            },
            include: { entries: true },
          });

          if (existing) {
            if (existing.requestHash !== requestHash) {
              throw new Error("IDEMPOTENCY_CONFLICT");
            }

            return { transaction: existing, replayed: true };
          }

          const sourceWalletId =
            type === "TRANSFER"
              ? input.sourceWalletId!
              : type === "WITHDRAWAL"
                ? input.walletId!
                : null;

          const destinationWalletId =
            type === "TRANSFER"
              ? input.destinationWalletId!
              : type === "DEPOSIT"
                ? input.walletId!
                : null;

          // Lock wallet rows in a deterministic order to reduce
          // deadlocks when concurrent transfers overlap.
          // Lock and retrieve wallets in deterministic order.
          const walletIds = [
            sourceWalletId,
            destinationWalletId,
          ]
            .filter((id): id is string => id !== null)
            .sort();

          const wallets = walletIds.length
            ? await tx.$queryRaw<
                Array<{
                  id: string;
                  userId: string;
                  currency: string;
                  balance: bigint;
                }>
              >`
                SELECT
                  "id",
                  "userId",
                  "currency",
                  "balance"
                FROM "Wallet"
                WHERE "id" IN (SELECT unnest(ARRAY[${Prisma.join(walletIds)}]::uuid[]))
                ORDER BY "id"
                FOR UPDATE
              `
            : [];

          const walletMap = new Map(
            wallets.map((wallet) => [wallet.id, wallet])
          );

          const source = sourceWalletId
            ? walletMap.get(sourceWalletId) ?? null
            : null;

          const destination = destinationWalletId
            ? walletMap.get(destinationWalletId) ?? null
            : null;

          if (type === "DEPOSIT" || type === "WITHDRAWAL") {
            if (!source && !destination) {
              throw new Error("WALLET_NOT_FOUND");
            }

            const wallet = source ?? destination!;

            if (wallet.userId !== userId) {
              throw new Error("WALLET_NOT_FOUND");
            }
          }

          if (
            type === "TRANSFER" &&
            (!source || source.userId !== userId || !destination)
          ) {
            throw new Error("WALLET_NOT_FOUND");
          }

          if (
            (source && source.currency !== "INR") ||
            (destination && destination.currency !== "INR")
          ) {
            throw new Error("UNSUPPORTED_CURRENCY");
          }

          if (
            type === "TRANSFER" &&
            source!.currency !== destination!.currency
          ) {
            throw new Error("CURRENCY_MISMATCH");
          }

          if (source && source.balance < amount) {
            throw new Error("INSUFFICIENT_FUNDS");
          }

          const transaction = await tx.transaction.create({
            data: {
              userId,
              type,
              amount,
              currency: "INR",
              sourceWalletId,
              destinationWalletId,
              idempotencyKey: key,
              requestHash,
            },
          });

          if (source) {
            // Conditional debit is an additional safeguard.
            const debit = await tx.wallet.updateMany({
              where: {
                id: source.id,
                balance: { gte: amount },
              },
              data: {
                balance: { decrement: amount },
              },
            });

            if (debit.count !== 1) {
              throw new Error("INSUFFICIENT_FUNDS");
            }
          }

          if (destination) {
            await tx.wallet.update({
              where: { id: destination.id },
              data: { balance: { increment: amount } },
            });
          }

          const entries =
            type === "TRANSFER"
              ? [
                  {
                    transactionId: transaction.id,
                    walletId: source!.id,
                    accountCode: `WALLET:${source!.id}`,
                    direction: "DEBIT" as const,
                    amount,
                  },
                  {
                    transactionId: transaction.id,
                    walletId: destination!.id,
                    accountCode: `WALLET:${destination!.id}`,
                    direction: "CREDIT" as const,
                    amount,
                  },
                ]
              : type === "DEPOSIT"
                ? [
                    {
                      transactionId: transaction.id,
                      walletId: null,
                      accountCode: "CLEARING_INR",
                      direction: "DEBIT" as const,
                      amount,
                    },
                    {
                      transactionId: transaction.id,
                      walletId: destination!.id,
                      accountCode: `WALLET:${destination!.id}`,
                      direction: "CREDIT" as const,
                      amount,
                    },
                  ]
                : [
                    {
                      transactionId: transaction.id,
                      walletId: source!.id,
                      accountCode: `WALLET:${source!.id}`,
                      direction: "DEBIT" as const,
                      amount,
                    },
                    {
                      transactionId: transaction.id,
                      walletId: null,
                      accountCode: "CLEARING_INR",
                      direction: "CREDIT" as const,
                      amount,
                    },
                  ];

          await tx.ledgerEntry.createMany({ data: entries });

          const completed = await tx.transaction.update({
            where: { id: transaction.id },
            data: { status: "COMPLETED" },
            include: { entries: true },
          });

          return { transaction: completed, replayed: false };
        }, {
          isolationLevel: Prisma.TransactionIsolationLevel.ReadCommitted,
        });

        return reply.code(result.replayed ? 200 : 201).send({
          message: result.replayed
            ? "Returning previous transaction result"
            : "Transaction completed",
          replayed: result.replayed,
          transaction: {
            id: result.transaction.id,
            type: result.transaction.type,
            status: result.transaction.status,
            amountPaise: result.transaction.amount.toString(),
            currency: result.transaction.currency,
            createdAt: result.transaction.createdAt,
            entries: result.transaction.entries.map((entry) => ({
              accountCode: entry.accountCode,
              direction: entry.direction,
              amountPaise: entry.amount.toString(),
            })),
          },
        });
      } catch (error) {
        if (
          error instanceof Error &&
          error.message === "IDEMPOTENCY_CONFLICT"
        ) {
          return reply.code(409).send({
            error: "IdempotencyConflict",
            message: "This key was already used for a different request",
          });
        }

        if (
          error instanceof Error &&
          error.message === "WALLET_NOT_FOUND"
        ) {
          return reply.code(404).send({
            error: "NotFound",
            message: "Wallet not found",
          });
        }

        if (
          error instanceof Error &&
          error.message === "INSUFFICIENT_FUNDS"
        ) {
          return reply.code(409).send({
            error: "InsufficientFunds",
            message: "Wallet balance is insufficient",
          });
        }

        if (
          error instanceof Error &&
          ["UNSUPPORTED_CURRENCY", "CURRENCY_MISMATCH"].includes(
            error.message,
          )
        ) {
          return reply.code(400).send({
            error: "CurrencyError",
            message: "Only matching INR wallets are supported",
          });
        }

        if (
          error instanceof Prisma.PrismaClientKnownRequestError &&
          error.code === "P2002"
        ) {
          // A concurrent request may have won the idempotency-key race.
          const previous = await prisma.transaction.findUnique({
            where: {
              userId_idempotencyKey: {
                userId,
                idempotencyKey: key,
              },
            },
            include: { entries: true },
          });

          if (previous) {
            if (previous.requestHash !== requestHash) {
              return reply.code(409).send({
                error: "IdempotencyConflict",
                message: "This key was already used for a different request",
              });
            }

            return reply.code(200).send({
              message: "Returning previous transaction result",
              replayed: true,
              transaction: {
                id: previous.id,
                type: previous.type,
                status: previous.status,
                amountPaise: previous.amount.toString(),
                currency: previous.currency,
                createdAt: previous.createdAt,
              },
            });
          }
        }

        request.log.error({ err: error }, "Transaction failed");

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

      return execute(request, reply, "DEPOSIT", parsed.data);
    });

    app.post("/withdraw", { preHandler: authenticate }, async (request, reply) => {
      const parsed = withdrawalSchema.safeParse(request.body);
      if (!parsed.success) {
        return reply.code(400).send({
          error: "ValidationError",
          details: parsed.error.flatten(),
        });
      }

      return execute(request, reply, "WITHDRAWAL", parsed.data);
    });

    app.post("/transfer", { preHandler: authenticate }, async (request, reply) => {
      const parsed = transferSchema.safeParse(request.body);
      if (!parsed.success) {
        return reply.code(400).send({
          error: "ValidationError",
          details: parsed.error.flatten(),
        });
      }

      return execute(request, reply, "TRANSFER", parsed.data);
    });

    app.get("/:id", { preHandler: authenticate }, async (request, reply) => {
      const parsed = z.object({ id: z.string().uuid() }).safeParse(
        request.params,
      );

      if (!parsed.success) {
        return reply.code(400).send({
          error: "ValidationError",
          message: "Transaction ID must be a UUID",
        });
      }

      const user = request.user as { sub: string };

      const transaction = await prisma.transaction.findFirst({
        where: {
          id: parsed.data.id,
          userId: user.sub,
        },
        include: { entries: true },
      });

      if (!transaction) {
        return reply.code(404).send({
          error: "NotFound",
          message: "Transaction not found",
        });
      }

      return {
        transaction: {
          id: transaction.id,
          type: transaction.type,
          status: transaction.status,
          amountPaise: transaction.amount.toString(),
          currency: transaction.currency,
          createdAt: transaction.createdAt,
          entries: transaction.entries.map((entry) => ({
            accountCode: entry.accountCode,
            direction: entry.direction,
            amountPaise: entry.amount.toString(),
          })),
        },
      };
    });
  };
