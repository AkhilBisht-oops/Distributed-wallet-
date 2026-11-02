
import type {
  FastifyPluginAsync,
  preHandlerHookHandler,
} from "fastify";
import type { PrismaClient } from "@prisma/client";
import { z } from "zod";

type WalletOptions = {
  prisma: PrismaClient;
};

const walletParamsSchema = z.object({
  id: z.string().uuid(),
});

const createWalletSchema = z.object({
  currency: z.literal("INR").optional(),
}).strict();

export const walletRoutes: FastifyPluginAsync<WalletOptions> =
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

    // Convert BigInt to a JSON-safe string.
    // All monetary amounts are expressed in paise.
    const serializeWallet = (wallet: {
      id: string;
      userId: string;
      currency: string;
      balance: bigint;
      createdAt: Date;
      updatedAt: Date;
    }) => ({
      id: wallet.id,
      userId: wallet.userId,
      currency: wallet.currency,
      balance: wallet.balance.toString(),
      balanceUnit: "paise",
      createdAt: wallet.createdAt,
      updatedAt: wallet.updatedAt,
    });

    // POST /api/wallets
    app.post(
      "/",
      { preHandler: authenticate },
      async (request, reply) => {
        const parsed = createWalletSchema.safeParse(
          request.body ?? {},
        );

        if (!parsed.success) {
          return reply.code(400).send({
            error: "ValidationError",
            details: parsed.error.flatten(),
          });
        }

        const tokenUser = request.user as { sub: string };

        const wallet = await prisma.wallet.create({
          data: {
            userId: tokenUser.sub,
            currency: parsed.data.currency ?? "INR",
            balance: 0n,
          },
        });

        return reply.code(201).send({
          message: "Wallet created successfully",
          wallet: serializeWallet(wallet),
        });
      },
    );

    // GET /api/wallets
    app.get(
      "/",
      { preHandler: authenticate },
      async (request) => {
        const tokenUser = request.user as { sub: string };

        const wallets = await prisma.wallet.findMany({
          where: { userId: tokenUser.sub },
          orderBy: { createdAt: "desc" },
        });

        return {
          wallets: wallets.map(serializeWallet),
        };
      },
    );

    
    // GET /api/wallets/:id/transactions?limit=20&cursor=<uuid>
    app.get(
      "/:id/transactions",
      { preHandler: authenticate },
      async (request, reply) => {
        const params = walletParamsSchema.safeParse(request.params);

        const querySchema = z.object({
          limit: z.coerce.number().int().min(1).max(100).default(20),
          cursor: z.string().uuid().optional(),
        }).strict();

        const query = querySchema.safeParse(request.query);

        if (!params.success || !query.success) {
          return reply.code(400).send({
            error: "ValidationError",
            message: "Invalid wallet ID or pagination parameters",
          });
        }

        const tokenUser = request.user as { sub: string };
        const walletId = params.data.id;
        const { limit, cursor } = query.data;

        // Verify ownership before querying the wallet's history.
        const wallet = await prisma.wallet.findFirst({
          where: {
            id: walletId,
            userId: tokenUser.sub,
          },
          select: { id: true },
        });

        if (!wallet) {
          return reply.code(404).send({
            error: "NotFound",
            message: "Wallet not found",
          });
        }

        const historyWhere = {
          OR: [
            { sourceWalletId: walletId },
            { destinationWalletId: walletId },
          ],
        };

        // Reject cursors that don't belong to this wallet's history.
        if (cursor) {
          const cursorTransaction = await prisma.transaction.findFirst({
            where: {
              id: cursor,
              ...historyWhere,
            },
            select: { id: true },
          });

          if (!cursorTransaction) {
            return reply.code(400).send({
              error: "ValidationError",
              message: "Invalid cursor for this wallet",
            });
          }
        }

        const transactions = await prisma.transaction.findMany({
          where: historyWhere,
          orderBy: [
            { createdAt: "desc" },
            { id: "desc" },
          ],
          take: limit + 1,
          ...(cursor ? {
            cursor: { id: cursor },
            skip: 1,
          } : {}),
          include: {
            entries: {
              where: { walletId },
              select: {
                direction: true,
                amount: true,
                createdAt: true,
              },
            },
          },
        });

        const hasMore = transactions.length > limit;
        const page = transactions.slice(0, limit);
        const last = page[page.length - 1];

        return {
          walletId,
          transactions: page.map((transaction) => ({
            id: transaction.id,
            type: transaction.type,
            status: transaction.status,
            amountPaise: transaction.amount.toString(),
            currency: transaction.currency,
            createdAt: transaction.createdAt,
            entries: transaction.entries.map((entry) => ({
              direction: entry.direction,
              amountPaise: entry.amount.toString(),
              createdAt: entry.createdAt,
            })),
          })),
          pagination: {
            limit,
            hasMore,
            nextCursor: hasMore && last ? last.id : null,
          },
        };
      },
    );


    // GET /api/wallets/:id
    app.get(
      "/:id",
      { preHandler: authenticate },
      async (request, reply) => {
        const params = walletParamsSchema.safeParse(
          request.params,
        );

        if (!params.success) {
          return reply.code(400).send({
            error: "ValidationError",
            message: "Wallet ID must be a valid UUID",
          });
        }

        const tokenUser = request.user as { sub: string };

        // Filter by both wallet ID and owner ID.
        const wallet = await prisma.wallet.findFirst({
          where: {
            id: params.data.id,
            userId: tokenUser.sub,
          },
        });

        if (!wallet) {
          return reply.code(404).send({
            error: "NotFound",
            message: "Wallet not found",
          });
        }

        return {
          wallet: serializeWallet(wallet),
        };
      },
    );

    // GET /api/wallets/:id/balance
    app.get(
      "/:id/balance",
      { preHandler: authenticate },
      async (request, reply) => {
        const params = walletParamsSchema.safeParse(
          request.params,
        );

        if (!params.success) {
          return reply.code(400).send({
            error: "ValidationError",
            message: "Wallet ID must be a valid UUID",
          });
        }

        const tokenUser = request.user as { sub: string };

        const wallet = await prisma.wallet.findFirst({
          where: {
            id: params.data.id,
            userId: tokenUser.sub,
          },
          select: {
            id: true,
            currency: true,
            balance: true,
          },
        });

        if (!wallet) {
          return reply.code(404).send({
            error: "NotFound",
            message: "Wallet not found",
          });
        }

        return {
          walletId: wallet.id,
          currency: wallet.currency,
          balance: wallet.balance.toString(),
          balanceUnit: "paise",
        };
      },
    );
  };
