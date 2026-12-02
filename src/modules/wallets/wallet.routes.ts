import { randomUUID } from "node:crypto";
import type { FastifyPluginAsync, preHandlerHookHandler } from "fastify";
import { z } from "zod";
import type { DatabaseCluster } from "../../db/clients.js";
import type { RedisCoordination } from "../../cache/redis.js";

type WalletOptions = {
  cluster: DatabaseCluster;
  redis: RedisCoordination;
};

const walletParamsSchema = z.object({
  id: z.string().uuid(),
});

const createWalletSchema = z
  .object({
    currency: z.literal("INR").optional(),
  })
  .strict();

export const walletRoutes: FastifyPluginAsync<WalletOptions> = async (
  app,
  { cluster, redis },
) => {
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

  const serializeWallet = (
    wallet: {
      id: string;
      userId: string;
      currency: string;
      balance: bigint;
      reservedBalance: bigint;
      createdAt: Date;
      updatedAt: Date;
    },
    shardId: string,
  ) => ({
    id: wallet.id,
    userId: wallet.userId,
    currency: wallet.currency,
    balance: wallet.balance.toString(),
    reservedBalance: wallet.reservedBalance.toString(),
    totalBalance: (wallet.balance + wallet.reservedBalance).toString(),
    balanceUnit: "paise",
    shardId,
    createdAt: wallet.createdAt,
    updatedAt: wallet.updatedAt,
  });

  // POST /api/wallets
  app.post("/", { preHandler: authenticate }, async (request, reply) => {
    const parsed = createWalletSchema.safeParse(request.body ?? {});

    if (!parsed.success) {
      return reply.code(400).send({
        error: "ValidationError",
        details: parsed.error.flatten(),
      });
    }

    const tokenUser = request.user as { sub: string };
    const walletId = randomUUID();
    const { shardId, client } = cluster.getShardForWallet(walletId);

    const wallet = await client.wallet.create({
      data: {
        id: walletId,
        userId: tokenUser.sub,
        currency: parsed.data.currency ?? "INR",
        balance: 0n,
        reservedBalance: 0n,
      },
    });

    return reply.code(201).send({
      message: "Wallet created successfully",
      wallet: serializeWallet(wallet, shardId),
    });
  });

  // GET /api/wallets (scatter-gather across all shards)
  app.get("/", { preHandler: authenticate }, async (request) => {
    const tokenUser = request.user as { sub: string };

    const perShard = await Promise.all(
      Array.from(cluster.shards.entries()).map(async ([shardId, client]) => {
        const rows = await client.wallet.findMany({
          where: { userId: tokenUser.sub },
          orderBy: { createdAt: "desc" },
        });
        return rows.map((w) => serializeWallet(w, shardId));
      }),
    );

    const wallets = perShard
      .flat()
      .sort(
        (a, b) =>
          new Date(b.createdAt).getTime() - new Date(a.createdAt).getTime(),
      );

    return { wallets };
  });

  // GET /api/wallets/:id/transactions?limit=20&cursor=<uuid>
  app.get(
    "/:id/transactions",
    { preHandler: authenticate },
    async (request, reply) => {
      const params = walletParamsSchema.safeParse(request.params);

      const querySchema = z
        .object({
          limit: z.coerce.number().int().min(1).max(100).default(20),
          cursor: z.string().uuid().optional(),
        })
        .strict();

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
      const { shardId, client } = cluster.getShardForWallet(walletId);

      const wallet = await client.wallet.findFirst({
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
        OR: [{ sourceWalletId: walletId }, { destinationWalletId: walletId }],
      };

      if (cursor) {
        const cursorTransaction = await client.transaction.findFirst({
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

      const transactions = await client.transaction.findMany({
        where: historyWhere,
        orderBy: [{ createdAt: "desc" }, { id: "desc" }],
        take: limit + 1,
        ...(cursor
          ? {
              cursor: { id: cursor },
              skip: 1,
            }
          : {}),
        include: {
          entries: {
            where: { walletId },
            select: {
              accountCode: true,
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
        shardId,
        transactions: page.map((transaction) => ({
          id: transaction.id,
          type: transaction.type,
          kind: transaction.kind,
          status: transaction.status,
          sagaId: transaction.sagaId,
          amountPaise: transaction.amount.toString(),
          currency: transaction.currency,
          createdAt: transaction.createdAt,
          entries: transaction.entries.map((entry) => ({
            accountCode: entry.accountCode,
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
  app.get("/:id", { preHandler: authenticate }, async (request, reply) => {
    const params = walletParamsSchema.safeParse(request.params);

    if (!params.success) {
      return reply.code(400).send({
        error: "ValidationError",
        message: "Wallet ID must be a valid UUID",
      });
    }

    const tokenUser = request.user as { sub: string };
    const { shardId, client } = cluster.getShardForWallet(params.data.id);

    const wallet = await client.wallet.findFirst({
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
      wallet: serializeWallet(wallet, shardId),
    };
  });

  // GET /api/wallets/:id/balance
  app.get(
    "/:id/balance",
    { preHandler: authenticate },
    async (request, reply) => {
      const params = walletParamsSchema.safeParse(request.params);

      if (!params.success) {
        return reply.code(400).send({
          error: "ValidationError",
          message: "Wallet ID must be a valid UUID",
        });
      }

      const tokenUser = request.user as { sub: string };
      const walletId = params.data.id;

      const cached = await redis.getCachedBalance(walletId);
      if (cached) {
        if (cached.userId !== tokenUser.sub) {
          return reply.code(404).send({
            error: "NotFound",
            message: "Wallet not found",
          });
        }

        reply.header("X-Cache", "HIT");
        const total = (
          BigInt(cached.balance) + BigInt(cached.reservedBalance)
        ).toString();
        return {
          walletId: cached.walletId,
          currency: cached.currency,
          balance: cached.balance,
          reservedBalance: cached.reservedBalance,
          totalBalance: total,
          balanceUnit: "paise",
          shardId: cached.shardId,
        };
      }

      const { shardId, client } = cluster.getShardForWallet(walletId);
      const wallet = await client.wallet.findFirst({
        where: {
          id: walletId,
          userId: tokenUser.sub,
        },
        select: {
          id: true,
          userId: true,
          currency: true,
          balance: true,
          reservedBalance: true,
        },
      });

      if (!wallet) {
        return reply.code(404).send({
          error: "NotFound",
          message: "Wallet not found",
        });
      }

      await redis.setCachedBalance({
        walletId: wallet.id,
        userId: wallet.userId,
        currency: wallet.currency,
        balance: wallet.balance.toString(),
        reservedBalance: wallet.reservedBalance.toString(),
        shardId,
      });

      reply.header("X-Cache", "MISS");
      return {
        walletId: wallet.id,
        currency: wallet.currency,
        balance: wallet.balance.toString(),
        reservedBalance: wallet.reservedBalance.toString(),
        totalBalance: (wallet.balance + wallet.reservedBalance).toString(),
        balanceUnit: "paise",
        shardId,
      };
    },
  );
};
