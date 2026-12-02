import { randomUUID } from "node:crypto";
import { Prisma as CoordPrisma } from "@prisma/coordinator-client";
import { Prisma as ShardPrisma } from "@prisma/shard-client";
import type { DatabaseCluster } from "../db/clients.js";
import type { RedisCoordination } from "../cache/redis.js";
import {
  claimIdempotency,
  finalizeIdempotency,
  releaseIdempotency,
} from "./idempotency.js";
import {
  buildCrossShardReserveEntries,
  buildDepositEntries,
  buildSameShardTransferEntries,
  buildWithdrawalEntries,
  hashCanonicalRequest,
} from "./ledger.js";

export class DomainError extends Error {
  constructor(
    public readonly statusCode: number,
    public readonly code: string,
    message: string,
  ) {
    super(message);
  }
}

export interface TransactionExecutionInput {
  userId: string;
  idempotencyKey: string;
  type: "DEPOSIT" | "WITHDRAWAL" | "TRANSFER";
  walletId?: string;
  sourceWalletId?: string;
  destinationWalletId?: string;
  amountPaise: string;
}

export interface TransactionExecutionResult {
  statusCode: number;
  body: Record<string, unknown>;
}

interface LockedWalletRow {
  id: string;
  userId: string;
  currency: string;
  balance: bigint;
  reservedBalance: bigint;
}

export class TransactionService {
  constructor(
    private readonly cluster: DatabaseCluster,
    private readonly redis: RedisCoordination,
    private readonly sagaMaxRetries = 5,
  ) {}

  async execute(input: TransactionExecutionInput): Promise<TransactionExecutionResult> {
    if (
      input.type === "TRANSFER" &&
      input.sourceWalletId === input.destinationWalletId
    ) {
      throw new DomainError(
        400,
        "ValidationError",
        "Source and destination wallets must be different",
      );
    }

    const amount = BigInt(input.amountPaise);
    if (amount <= 0n) {
      throw new DomainError(
        400,
        "ValidationError",
        "amountPaise must be a positive integer",
      );
    }

    const canonicalRequest = {
      type: input.type,
      walletId: input.walletId ?? null,
      sourceWalletId: input.sourceWalletId ?? null,
      destinationWalletId: input.destinationWalletId ?? null,
      amountPaise: input.amountPaise,
    };
    const requestHash = hashCanonicalRequest(canonicalRequest);

    const primaryWalletId =
      input.type === "TRANSFER" ? input.sourceWalletId! : input.walletId!;
    const sourceShardId = this.cluster.router.getShardForWallet(primaryWalletId);
    const destinationShardId =
      input.type === "TRANSFER"
        ? this.cluster.router.getShardForWallet(input.destinationWalletId!)
        : sourceShardId;
    const isCrossShard =
      input.type === "TRANSFER" && sourceShardId !== destinationShardId;

    const claim = await claimIdempotency(this.cluster.coord, {
      userId: input.userId,
      idempotencyKey: input.idempotencyKey,
      requestHash,
      operationType: input.type,
      shardId: sourceShardId,
      isCrossShard,
    });

    if (claim.kind === "CONFLICT") {
      throw new DomainError(
        409,
        "IdempotencyConflict",
        "This key was already used for a different request",
      );
    }

    if (claim.kind === "REPLAY") {
      const payload = (claim.record.responsePayload ?? {}) as Record<string, unknown>;
      return {
        statusCode: claim.record.status === "COMPLETED" ? 200 : (claim.record.httpStatus ?? 409),
        body: {
          ...payload,
          message:
            claim.record.status === "COMPLETED"
              ? "Returning previous transaction result"
              : (payload.message ?? "Returning previous failed transaction result"),
          replayed: true,
        },
      };
    }

    if (claim.kind === "IN_FLIGHT") {
      if (claim.record.isCrossShard) {
        const existingSaga = await this.cluster.coord.transferSaga.findUnique({
          where: { id: claim.record.transactionId },
        });
        if (existingSaga) {
          return {
            statusCode: 202,
            body: this.formatSagaAcceptedResponse(existingSaga, true),
          };
        }
      }

      throw new DomainError(
        409,
        "IdempotencyInProgress",
        "A request with this Idempotency-Key is currently in progress",
      );
    }

    // Either CLAIMED or RECOVER (after stale lease)
    const idempotencyId = claim.record.id;
    const preAllocatedTxId = claim.record.transactionId;

    try {
      if (isCrossShard) {
        return await this.executeCrossShardTransfer({
          idempotencyId,
          sagaId: preAllocatedTxId,
          userId: input.userId,
          idempotencyKey: input.idempotencyKey,
          requestHash,
          sourceWalletId: input.sourceWalletId!,
          destinationWalletId: input.destinationWalletId!,
          sourceShardId,
          destinationShardId,
          amount,
        });
      }

      return await this.executeLocalShardTransaction({
        idempotencyId,
        transactionId: preAllocatedTxId,
        userId: input.userId,
        idempotencyKey: input.idempotencyKey,
        requestHash,
        type: input.type,
        walletId: input.walletId,
        sourceWalletId: input.sourceWalletId,
        destinationWalletId: input.destinationWalletId,
        shardId: sourceShardId,
        amount,
      });
    } catch (error) {
      if (error instanceof DomainError) {
        const failurePayload = {
          error: error.code,
          message: error.message,
        };
        await finalizeIdempotency(
          this.cluster.coord,
          idempotencyId,
          "FAILED",
          error.statusCode,
          failurePayload,
        );
        throw error;
      }

      // Unknown/transient error: release IN_PROGRESS if we haven't committed
      // so the client can safely retry with the same Idempotency-Key.
      await releaseIdempotency(this.cluster.coord, idempotencyId).catch(() => {});
      throw error;
    }
  }

  private async executeLocalShardTransaction(params: {
    idempotencyId: string;
    transactionId: string;
    userId: string;
    idempotencyKey: string;
    requestHash: string;
    type: "DEPOSIT" | "WITHDRAWAL" | "TRANSFER";
    walletId?: string;
    sourceWalletId?: string;
    destinationWalletId?: string;
    shardId: string;
    amount: bigint;
  }): Promise<TransactionExecutionResult> {
    const shard = this.cluster.getShard(params.shardId);

    const sourceWalletId =
      params.type === "TRANSFER"
        ? params.sourceWalletId!
        : params.type === "WITHDRAWAL"
          ? params.walletId!
          : null;

    const destinationWalletId =
      params.type === "TRANSFER"
        ? params.destinationWalletId!
        : params.type === "DEPOSIT"
          ? params.walletId!
          : null;

    const txResult = await shard.$transaction(
      async (tx) => {
        // Guard against stale-lease recovery after shard already committed.
        const already = await tx.transaction.findUnique({
          where: {
            userId_idempotencyKey: {
              userId: params.userId,
              idempotencyKey: params.idempotencyKey,
            },
          },
          include: { entries: true },
        });

        if (already) {
          if (already.requestHash !== params.requestHash) {
            throw new DomainError(
              409,
              "IdempotencyConflict",
              "This key was already used for a different request",
            );
          }
          return { transaction: already, recoveredReplay: true };
        }

        const walletIds = [sourceWalletId, destinationWalletId]
          .filter((id): id is string => id !== null)
          .sort();

        const wallets = await tx.$queryRaw<LockedWalletRow[]>`
          SELECT "id", "userId", "currency", "balance", "reservedBalance"
          FROM "Wallet"
          WHERE "id" IN (SELECT unnest(ARRAY[${ShardPrisma.join(walletIds)}]::uuid[]))
          ORDER BY "id"
          FOR UPDATE
        `;

        const walletMap = new Map(wallets.map((w) => [w.id, w]));
        const source = sourceWalletId ? (walletMap.get(sourceWalletId) ?? null) : null;
        const destination = destinationWalletId
          ? (walletMap.get(destinationWalletId) ?? null)
          : null;

        if (params.type === "DEPOSIT" || params.type === "WITHDRAWAL") {
          const wallet = source ?? destination;
          if (!wallet || wallet.userId !== params.userId) {
            throw new DomainError(404, "NotFound", "Wallet not found");
          }
        }

        if (
          params.type === "TRANSFER" &&
          (!source || source.userId !== params.userId || !destination)
        ) {
          throw new DomainError(404, "NotFound", "Wallet not found");
        }

        if (
          (source && source.currency !== "INR") ||
          (destination && destination.currency !== "INR")
        ) {
          throw new DomainError(
            400,
            "CurrencyError",
            "Only matching INR wallets are supported",
          );
        }

        if (source && source.balance < params.amount) {
          throw new DomainError(
            409,
            "InsufficientFunds",
            "Wallet balance is insufficient",
          );
        }

        if (source) {
          const debit = await tx.wallet.updateMany({
            where: {
              id: source.id,
              balance: { gte: params.amount },
            },
            data: {
              balance: { decrement: params.amount },
            },
          });

          if (debit.count !== 1) {
            throw new DomainError(
              409,
              "InsufficientFunds",
              "Wallet balance is insufficient",
            );
          }
        }

        if (destination) {
          await tx.wallet.update({
            where: { id: destination.id },
            data: { balance: { increment: params.amount } },
          });
        }

        const transaction = await tx.transaction.create({
          data: {
            id: params.transactionId,
            userId: params.userId,
            type: params.type,
            kind: "STANDARD",
            status: "COMPLETED",
            amount: params.amount,
            currency: "INR",
            sourceWalletId,
            destinationWalletId,
            idempotencyKey: params.idempotencyKey,
            requestHash: params.requestHash,
          },
        });

        const entries =
          params.type === "TRANSFER"
            ? buildSameShardTransferEntries(
                transaction.id,
                source!.id,
                destination!.id,
                params.amount,
              )
            : params.type === "DEPOSIT"
              ? buildDepositEntries(transaction.id, destination!.id, params.amount)
              : buildWithdrawalEntries(transaction.id, source!.id, params.amount);

        await tx.ledgerEntry.createMany({ data: entries });

        await tx.outboxEvent.create({
          data: {
            id: randomUUID(),
            aggregateType: "Transaction",
            aggregateId: transaction.id,
            eventType: `${params.type}_COMPLETED`,
            sequence: 1,
            payload: {
              transactionId: transaction.id,
              userId: params.userId,
              type: params.type,
              shardId: params.shardId,
              sourceWalletId,
              destinationWalletId,
              amountPaise: params.amount.toString(),
              currency: "INR",
            },
          },
        });

        const completed = await tx.transaction.findUniqueOrThrow({
          where: { id: transaction.id },
          include: { entries: true },
        });

        return { transaction: completed, recoveredReplay: false };
      },
      { isolationLevel: ShardPrisma.TransactionIsolationLevel.ReadCommitted },
    );

    const responseBody = {
      message: txResult.recoveredReplay
        ? "Returning previous transaction result"
        : "Transaction completed",
      replayed: txResult.recoveredReplay,
      executionMode: "SINGLE_SHARD_ACID",
      shardId: params.shardId,
      transaction: {
        id: txResult.transaction.id,
        type: txResult.transaction.type,
        kind: txResult.transaction.kind,
        status: txResult.transaction.status,
        amountPaise: txResult.transaction.amount.toString(),
        currency: txResult.transaction.currency,
        createdAt: txResult.transaction.createdAt,
        entries: txResult.transaction.entries.map((entry) => ({
          accountCode: entry.accountCode,
          direction: entry.direction,
          amountPaise: entry.amount.toString(),
        })),
      },
    };

    await finalizeIdempotency(
      this.cluster.coord,
      params.idempotencyId,
      "COMPLETED",
      201,
      responseBody,
    );

    await this.redis.invalidateWalletBalance(
      ...[sourceWalletId, destinationWalletId].filter((id): id is string => Boolean(id)),
    );

    return {
      statusCode: txResult.recoveredReplay ? 200 : 201,
      body: responseBody,
    };
  }

  private async executeCrossShardTransfer(params: {
    idempotencyId: string;
    sagaId: string;
    userId: string;
    idempotencyKey: string;
    requestHash: string;
    sourceWalletId: string;
    destinationWalletId: string;
    sourceShardId: string;
    destinationShardId: string;
    amount: bigint;
  }): Promise<TransactionExecutionResult> {
    const sourceShard = this.cluster.getShard(params.sourceShardId);

    // Ensure durable TransferSaga record exists before reserving on source shard.
    // On stale-lease recovery, reuse the existing saga if already created.
    let saga = await this.cluster.coord.transferSaga.findUnique({
      where: { id: params.sagaId },
    });

    if (!saga) {
      try {
        saga = await this.cluster.coord.$transaction(async (tx) => {
          const created = await tx.transferSaga.create({
            data: {
              id: params.sagaId,
              userId: params.userId,
              idempotencyKey: params.idempotencyKey,
              requestHash: params.requestHash,
              sourceWalletId: params.sourceWalletId,
              destinationWalletId: params.destinationWalletId,
              sourceShard: params.sourceShardId,
              destinationShard: params.destinationShardId,
              amount: params.amount,
              currency: "INR",
              status: "INITIATED",
              maxRetries: this.sagaMaxRetries,
            },
          });

          await tx.sagaStepLog.create({
            data: {
              sagaId: created.id,
              fromStatus: null,
              toStatus: "INITIATED",
              detail: `Saga initiated (${params.sourceShardId} -> ${params.destinationShardId})`,
            },
          });

          await tx.outboxEvent.create({
            data: {
              id: randomUUID(),
              aggregateType: "TransferSaga",
              aggregateId: created.id,
              eventType: "TRANSFER_SAGA_INITIATED",
              sequence: 1,
              payload: {
                sagaId: created.id,
                userId: params.userId,
                sourceWalletId: params.sourceWalletId,
                destinationWalletId: params.destinationWalletId,
                sourceShard: params.sourceShardId,
                destinationShard: params.destinationShardId,
                amountPaise: params.amount.toString(),
              },
            },
          });

          return created;
        });
      } catch (err) {
        if (
          err instanceof CoordPrisma.PrismaClientKnownRequestError &&
          err.code === "P2002"
        ) {
          saga = await this.cluster.coord.transferSaga.findUniqueOrThrow({
            where: { id: params.sagaId },
          });
        } else {
          throw err;
        }
      }
    }

    // If a recovered saga already progressed beyond INITIATED, return its current status.
    if (saga.status !== "INITIATED") {
      const responseBody = this.formatSagaAcceptedResponse(saga, true);
      return { statusCode: 202, body: responseBody };
    }

    // Reserve funds on source shard atomically.
    const reserveIdempotencyKey = `saga:${saga.id}:reserve`;
    let reserveTxId: string;

    try {
      reserveTxId = await sourceShard.$transaction(async (tx) => {
        const existingReserve = await tx.transaction.findUnique({
          where: {
            userId_idempotencyKey: {
              userId: params.userId,
              idempotencyKey: reserveIdempotencyKey,
            },
          },
          select: { id: true },
        });
        if (existingReserve) {
          return existingReserve.id;
        }

        const wallets = await tx.$queryRaw<LockedWalletRow[]>`
          SELECT "id", "userId", "currency", "balance", "reservedBalance"
          FROM "Wallet"
          WHERE "id" = ${params.sourceWalletId}::uuid
          FOR UPDATE
        `;
        const source = wallets[0];

        if (!source || source.userId !== params.userId) {
          throw new DomainError(404, "NotFound", "Wallet not found");
        }

        if (source.currency !== "INR") {
          throw new DomainError(
            400,
            "CurrencyError",
            "Only INR wallets are supported",
          );
        }

        if (source.balance < params.amount) {
          throw new DomainError(
            409,
            "InsufficientFunds",
            "Wallet balance is insufficient",
          );
        }

        const reserved = await tx.wallet.updateMany({
          where: {
            id: source.id,
            balance: { gte: params.amount },
          },
          data: {
            balance: { decrement: params.amount },
            reservedBalance: { increment: params.amount },
          },
        });

        if (reserved.count !== 1) {
          throw new DomainError(
            409,
            "InsufficientFunds",
            "Wallet balance is insufficient",
          );
        }

        const txId = randomUUID();
        await tx.transaction.create({
          data: {
            id: txId,
            userId: params.userId,
            type: "TRANSFER",
            kind: "CROSS_SHARD_RESERVE",
            status: "COMPLETED",
            amount: params.amount,
            currency: "INR",
            sourceWalletId: params.sourceWalletId,
            destinationWalletId: params.destinationWalletId,
            sagaId: saga.id,
            idempotencyKey: reserveIdempotencyKey,
            requestHash: params.requestHash,
          },
        });

        const entries = buildCrossShardReserveEntries(
          txId,
          params.sourceWalletId,
          params.amount,
        );
        await tx.ledgerEntry.createMany({ data: entries });

        await tx.outboxEvent.create({
          data: {
            id: randomUUID(),
            aggregateType: "TransferSaga",
            aggregateId: saga.id,
            eventType: "TRANSFER_RESERVE_COMMITTED",
            sequence: 2,
            payload: {
              sagaId: saga.id,
              transactionId: txId,
              shardId: params.sourceShardId,
              sourceWalletId: params.sourceWalletId,
              amountPaise: params.amount.toString(),
            },
          },
        });

        return txId;
      });
    } catch (error) {
      if (error instanceof DomainError) {
        await this.cluster.coord.$transaction(async (tx) => {
          await tx.transferSaga.update({
            where: { id: saga.id },
            data: {
              status: "FAILED",
              lastError: error.message,
              completedAt: new Date(),
              version: { increment: 1 },
            },
          });
          await tx.sagaStepLog.create({
            data: {
              sagaId: saga.id,
              fromStatus: "INITIATED",
              toStatus: "FAILED",
              detail: error.message,
            },
          });
          await tx.outboxEvent.create({
            data: {
              id: randomUUID(),
              aggregateType: "TransferSaga",
              aggregateId: saga.id,
              eventType: "TRANSFER_SAGA_FAILED",
              sequence: 9,
              payload: {
                sagaId: saga.id,
                reason: error.message,
                amountPaise: params.amount.toString(),
              },
            },
          });
        });
      }
      throw error;
    }

    // Advance saga to DEBIT_RESERVED on coordinator.
    const updatedSaga = await this.cluster.coord.$transaction(async (tx) => {
      const next = await tx.transferSaga.update({
        where: { id: saga.id },
        data: {
          status: "DEBIT_RESERVED",
          sourceReserveTxId: reserveTxId,
          nextRetryAt: new Date(),
          version: { increment: 1 },
        },
      });

      await tx.sagaStepLog.create({
        data: {
          sagaId: saga.id,
          fromStatus: "INITIATED",
          toStatus: "DEBIT_RESERVED",
          detail: `Reserved ${params.amount.toString()} paise on ${params.sourceShardId} (tx=${reserveTxId})`,
        },
      });

      return next;
    });

    const responseBody = this.formatSagaAcceptedResponse(updatedSaga, false);

    // Record COMPLETED idempotency for the acceptance response; client polls /status
    // for asynchronous settlement outcome.
    await finalizeIdempotency(
      this.cluster.coord,
      params.idempotencyId,
      "COMPLETED",
      202,
      responseBody,
    );

    await this.redis.invalidateWalletBalance(params.sourceWalletId);
    await this.redis.notifySagaWakeup(updatedSaga.id);

    return {
      statusCode: 202,
      body: responseBody,
    };
  }

  private formatSagaAcceptedResponse(
    saga: {
      id: string;
      amount: bigint;
      currency: string;
      status: string;
      sourceShard: string;
      destinationShard: string;
      createdAt: Date;
    },
    replayed: boolean,
  ): Record<string, unknown> {
    const externalStatus =
      saga.status === "COMPLETED"
        ? "COMPLETED"
        : saga.status === "COMPENSATED"
          ? "COMPENSATED"
          : saga.status === "FAILED"
            ? "FAILED"
            : "PENDING";

    return {
      message: replayed
        ? "Returning previous cross-shard transfer status"
        : "Cross-shard transfer accepted and pending settlement",
      replayed,
      executionMode: "CROSS_SHARD_ASYNC",
      statusUrl: `/api/transactions/${saga.id}/status`,
      transaction: {
        id: saga.id,
        transferId: saga.id,
        type: "TRANSFER",
        status: externalStatus,
        sagaState: saga.status,
        sourceShard: saga.sourceShard,
        destinationShard: saga.destinationShard,
        amountPaise: saga.amount.toString(),
        currency: saga.currency,
        createdAt: saga.createdAt,
      },
    };
  }
}
