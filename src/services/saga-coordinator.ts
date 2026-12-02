import { randomUUID } from "node:crypto";
import { Prisma as CoordPrisma, type SagaStatus, type TransferSaga } from "@prisma/coordinator-client";
import type { DatabaseCluster } from "../db/clients.js";
import type { RedisCoordination } from "../cache/redis.js";
import {
  buildCrossShardCompensationEntries,
  buildCrossShardCreditEntries,
  buildCrossShardSettleEntries,
} from "./ledger.js";

export interface SagaFaultInjector {
  beforeCredit?: (saga: TransferSaga) => Promise<void> | void;
  afterCreditBeforeConfirm?: (saga: TransferSaga) => Promise<void> | void;
  beforeSettle?: (saga: TransferSaga) => Promise<void> | void;
  afterSettleBeforeComplete?: (saga: TransferSaga) => Promise<void> | void;
  beforeCompensate?: (saga: TransferSaga) => Promise<void> | void;
  afterCompensateBeforeMark?: (saga: TransferSaga) => Promise<void> | void;
}

export class PermanentSagaError extends Error {
  constructor(message: string) {
    super(message);
  }
}

interface LockedWalletRow {
  id: string;
  userId: string;
  currency: string;
  balance: bigint;
  reservedBalance: bigint;
}

type CreditResult =
  | { kind: "CREDITED"; txId: string }
  | { kind: "PERMANENT_REJECT"; reason: string };

const TERMINAL_STATES = new Set<SagaStatus>(["COMPLETED", "COMPENSATED", "FAILED"]);

export class SagaCoordinator {
  constructor(
    private readonly cluster: DatabaseCluster,
    private readonly redis: RedisCoordination,
    private readonly initiatedGraceMs = 5_000,
    private readonly baseRetryDelayMs = 100,
  ) {}

  async processPendingBatch(
    batchSize = 25,
    faultInjector?: SagaFaultInjector,
  ): Promise<number> {
    // Drain Redis wakeup hints (actual claim still uses Postgres SKIP LOCKED).
    await this.redis.drainSagaWakeups(batchSize);

    const claimed = await this.cluster.coord.$queryRaw<TransferSaga[]>`
      WITH due AS (
        SELECT "id"
        FROM "TransferSaga"
        WHERE "status" IN (
          'INITIATED'::"SagaStatus",
          'DEBIT_RESERVED'::"SagaStatus",
          'CREDIT_PENDING'::"SagaStatus",
          'CREDIT_CONFIRMED'::"SagaStatus",
          'COMPENSATING'::"SagaStatus"
        )
        AND "nextRetryAt" <= NOW()
        AND ("lockedUntil" IS NULL OR "lockedUntil" <= NOW())
        ORDER BY "nextRetryAt" ASC, "createdAt" ASC
        LIMIT ${batchSize}
        FOR UPDATE SKIP LOCKED
      )
      UPDATE "TransferSaga" AS s
      SET "lockedUntil" = NOW() + INTERVAL '15 seconds',
          "updatedAt" = NOW()
      FROM due
      WHERE s."id" = due."id"
      RETURNING s.*
    `;

    await Promise.all(
      claimed.map(async (saga) => {
        try {
          await this.driveSaga(saga.id, faultInjector);
        } catch {
          // Exceptions leave backoff/lock handled inside advanceOneStep; swallow here
          // so other sagas in the batch continue processing.
        } finally {
          await this.releaseLock(saga.id).catch(() => {});
        }
      }),
    );

    return claimed.length;
  }

  /**
   * Drives a single saga forward until it reaches a terminal state or pauses
   * for backoff / grace period.
   */
  async driveSaga(
    sagaId: string,
    faultInjector?: SagaFaultInjector,
  ): Promise<TransferSaga> {
    for (let guard = 0; guard < 10; guard++) {
      const before = await this.cluster.coord.transferSaga.findUniqueOrThrow({
        where: { id: sagaId },
      });

      if (TERMINAL_STATES.has(before.status)) {
        return before;
      }

      const after = await this.advanceOneStep(sagaId, faultInjector);
      if (TERMINAL_STATES.has(after.status)) {
        return after;
      }

      if (after.nextRetryAt.getTime() > Date.now() || after.status === before.status) {
        return after;
      }
    }

    return this.cluster.coord.transferSaga.findUniqueOrThrow({
      where: { id: sagaId },
    });
  }

  /**
   * Advances a saga by exactly one state-machine transition.
   * Exposed publicly so tests can inject crashes/faults after each individual step.
   */
  async advanceOneStep(
    sagaId: string,
    faultInjector?: SagaFaultInjector,
  ): Promise<TransferSaga> {
    const saga = await this.cluster.coord.transferSaga.findUniqueOrThrow({
      where: { id: sagaId },
    });

    if (TERMINAL_STATES.has(saga.status)) {
      return saga;
    }

    switch (saga.status) {
      case "INITIATED":
        return this.recoverInitiated(saga);
      case "DEBIT_RESERVED":
      case "CREDIT_PENDING":
        return this.executeCreditStep(saga, faultInjector);
      case "CREDIT_CONFIRMED":
        return this.executeSettleStep(saga, faultInjector);
      case "COMPENSATING":
        return this.executeCompensateStep(saga, faultInjector);
      default:
        return saga;
    }
  }

  private async recoverInitiated(saga: TransferSaga): Promise<TransferSaga> {
    const sourceShard = this.cluster.getShard(saga.sourceShard);
    const reserveTx = await sourceShard.transaction.findUnique({
      where: {
        userId_idempotencyKey: {
          userId: saga.userId,
          idempotencyKey: `saga:${saga.id}:reserve`,
        },
      },
      select: { id: true },
    });

    if (reserveTx) {
      return this.cluster.coord.$transaction(async (tx) => {
        const updated = await tx.transferSaga.update({
          where: { id: saga.id },
          data: {
            status: "DEBIT_RESERVED",
            sourceReserveTxId: reserveTx.id,
            lockedUntil: null,
            nextRetryAt: new Date(),
            version: { increment: 1 },
          },
        });
        await tx.sagaStepLog.create({
          data: {
            sagaId: saga.id,
            fromStatus: "INITIATED",
            toStatus: "DEBIT_RESERVED",
            detail: `Recovered reserved source tx=${reserveTx.id}`,
          },
        });
        return updated;
      });
    }

    // If still within API request grace period, wait before failing.
    if (Date.now() - saga.createdAt.getTime() < this.initiatedGraceMs) {
      return this.cluster.coord.transferSaga.update({
        where: { id: saga.id },
        data: {
          lockedUntil: null,
          nextRetryAt: new Date(Date.now() + 1_000),
        },
      });
    }

    // No source reserve happened and grace period elapsed -> fail cleanly.
    return this.cluster.coord.$transaction(async (tx) => {
      const updated = await tx.transferSaga.update({
        where: { id: saga.id },
        data: {
          status: "FAILED",
          lastError: "Source reservation never completed before timeout",
          completedAt: new Date(),
          lockedUntil: null,
          version: { increment: 1 },
        },
      });
      await tx.sagaStepLog.create({
        data: {
          sagaId: saga.id,
          fromStatus: "INITIATED",
          toStatus: "FAILED",
          detail: "Aborted stale INITIATED saga with no source reserve",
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
            reason: "Stale INITIATED timeout",
            amountPaise: saga.amount.toString(),
          },
        },
      });
      return updated;
    });
  }

  private async executeCreditStep(
    saga: TransferSaga,
    faultInjector?: SagaFaultInjector,
  ): Promise<TransferSaga> {
    const destinationShard = this.cluster.getShard(saga.destinationShard);
    const creditKey = `saga:${saga.id}:credit`;

    try {
      await faultInjector?.beforeCredit?.(saga);

      const creditResult = await destinationShard.$transaction<CreditResult>(
        async (tx) => {
          const fence = await tx.sagaFence.findUnique({
            where: { sagaId: saga.id },
          });
          if (fence?.status === "ABORTED") {
            return {
              kind: "PERMANENT_REJECT",
              reason: "Saga already fenced as ABORTED on destination shard",
            };
          }

          const existingCredit = await tx.transaction.findUnique({
            where: {
              userId_idempotencyKey: {
                userId: saga.userId,
                idempotencyKey: creditKey,
              },
            },
            select: { id: true },
          });
          if (existingCredit) {
            return { kind: "CREDITED", txId: existingCredit.id };
          }

          const wallets = await tx.$queryRaw<LockedWalletRow[]>`
            SELECT "id", "userId", "currency", "balance", "reservedBalance"
            FROM "Wallet"
            WHERE "id" = ${saga.destinationWalletId}::uuid
            FOR UPDATE
          `;
          const destination = wallets[0];

          if (!destination) {
            return {
              kind: "PERMANENT_REJECT",
              reason: "Destination wallet not found",
            };
          }

          if (destination.currency !== saga.currency) {
            return {
              kind: "PERMANENT_REJECT",
              reason: "Destination wallet currency mismatch",
            };
          }

          await tx.wallet.update({
            where: { id: destination.id },
            data: { balance: { increment: saga.amount } },
          });

          const txId = randomUUID();
          await tx.transaction.create({
            data: {
              id: txId,
              userId: saga.userId,
              type: "TRANSFER",
              kind: "CROSS_SHARD_CREDIT",
              status: "COMPLETED",
              amount: saga.amount,
              currency: saga.currency,
              sourceWalletId: saga.sourceWalletId,
              destinationWalletId: saga.destinationWalletId,
              sagaId: saga.id,
              idempotencyKey: creditKey,
              requestHash: saga.requestHash,
            },
          });

          const entries = buildCrossShardCreditEntries(
            txId,
            saga.destinationWalletId,
            saga.amount,
          );
          await tx.ledgerEntry.createMany({ data: entries });

          await tx.sagaFence.upsert({
            where: { sagaId: saga.id },
            create: {
              sagaId: saga.id,
              status: "CREDITED",
              transactionId: txId,
            },
            update: {},
          });

          await tx.outboxEvent.create({
            data: {
              id: randomUUID(),
              aggregateType: "TransferSaga",
              aggregateId: saga.id,
              eventType: "TRANSFER_CREDIT_COMMITTED",
              sequence: 3,
              payload: {
                sagaId: saga.id,
                transactionId: txId,
                shardId: saga.destinationShard,
                destinationWalletId: saga.destinationWalletId,
                amountPaise: saga.amount.toString(),
              },
            },
          });

          return { kind: "CREDITED", txId };
        },
      );

      if (creditResult.kind === "PERMANENT_REJECT") {
        await this.ensureAbortFence(saga);
        return this.transitionToCompensating(saga, creditResult.reason);
      }

      await faultInjector?.afterCreditBeforeConfirm?.(saga);

      const confirmed = await this.cluster.coord.$transaction(async (tx) => {
        const next = await tx.transferSaga.update({
          where: { id: saga.id },
          data: {
            status: "CREDIT_CONFIRMED",
            destinationCreditTxId: creditResult.txId,
            lastError: null,
            lockedUntil: null,
            nextRetryAt: new Date(),
            version: { increment: 1 },
          },
        });
        await tx.sagaStepLog.create({
          data: {
            sagaId: saga.id,
            fromStatus: saga.status,
            toStatus: "CREDIT_CONFIRMED",
            detail: `Credited destination on ${saga.destinationShard} (tx=${creditResult.txId})`,
          },
        });
        return next;
      });

      await this.redis.invalidateWalletBalance(saga.destinationWalletId);
      return confirmed;
    } catch (error) {
      if (error instanceof PermanentSagaError) {
        await this.ensureAbortFence(saga);
        return this.transitionToCompensating(saga, error.message);
      }

      const errMsg = error instanceof Error ? error.message : String(error);
      const nextRetryCount = saga.retryCount + 1;

      if (nextRetryCount >= saga.maxRetries) {
        // Fence-before-compensate: check destination shard atomically. If it
        // already credited, roll forward; otherwise place ABORTED fence and compensate.
        try {
          const fenceCheck = await this.tryFenceAbortOrDiscoverCredit(saga);
          if (fenceCheck.kind === "ALREADY_CREDITED") {
            const confirmed = await this.cluster.coord.$transaction(async (tx) => {
              const next = await tx.transferSaga.update({
                where: { id: saga.id },
                data: {
                  status: "CREDIT_CONFIRMED",
                  destinationCreditTxId: fenceCheck.txId,
                  lastError: null,
                  lockedUntil: null,
                  nextRetryAt: new Date(),
                  version: { increment: 1 },
                },
              });
              await tx.sagaStepLog.create({
                data: {
                  sagaId: saga.id,
                  fromStatus: saga.status,
                  toStatus: "CREDIT_CONFIRMED",
                  detail: `Discovered completed destination credit during fence check (tx=${fenceCheck.txId})`,
                },
              });
              return next;
            });
            await this.redis.invalidateWalletBalance(saga.destinationWalletId);
            return confirmed;
          }

          return this.transitionToCompensating(
            saga,
            `Max retries (${saga.maxRetries}) reached; destination fenced ABORTED (${errMsg})`,
          );
        } catch {
          // Destination shard still unreachable to fence -> remain in CREDIT_PENDING
          // with backoff rather than risking split-brain double-spend.
        }
      }

      const backoffMs = Math.min(30_000, this.baseRetryDelayMs * 2 ** nextRetryCount);
      return this.cluster.coord.$transaction(async (tx) => {
        const updated = await tx.transferSaga.update({
          where: { id: saga.id },
          data: {
            status: "CREDIT_PENDING",
            retryCount: nextRetryCount,
            nextRetryAt: new Date(Date.now() + backoffMs),
            lockedUntil: null,
            lastError: errMsg.slice(0, 500),
            version: { increment: 1 },
          },
        });
        await tx.sagaStepLog.create({
          data: {
            sagaId: saga.id,
            fromStatus: saga.status,
            toStatus: "CREDIT_PENDING",
            detail: `Transient credit error (attempt ${nextRetryCount}): ${errMsg.slice(0, 250)}`,
          },
        });
        return updated;
      });
    }
  }

  private async ensureAbortFence(saga: TransferSaga): Promise<void> {
    const destinationShard = this.cluster.getShard(saga.destinationShard);
    await destinationShard.sagaFence.upsert({
      where: { sagaId: saga.id },
      create: { sagaId: saga.id, status: "ABORTED" },
      update: {},
    });
  }

  private async tryFenceAbortOrDiscoverCredit(
    saga: TransferSaga,
  ): Promise<{ kind: "ABORTED" } | { kind: "ALREADY_CREDITED"; txId: string }> {
    const destinationShard = this.cluster.getShard(saga.destinationShard);
    const creditKey = `saga:${saga.id}:credit`;

    return destinationShard.$transaction(async (tx) => {
      const existingCredit = await tx.transaction.findUnique({
        where: {
          userId_idempotencyKey: {
            userId: saga.userId,
            idempotencyKey: creditKey,
          },
        },
        select: { id: true },
      });

      if (existingCredit) {
        await tx.sagaFence.upsert({
          where: { sagaId: saga.id },
          create: {
            sagaId: saga.id,
            status: "CREDITED",
            transactionId: existingCredit.id,
          },
          update: {},
        });
        return { kind: "ALREADY_CREDITED", txId: existingCredit.id };
      }

      const fence = await tx.sagaFence.upsert({
        where: { sagaId: saga.id },
        create: { sagaId: saga.id, status: "ABORTED" },
        update: {},
      });

      if (fence.status === "CREDITED" && fence.transactionId) {
        return { kind: "ALREADY_CREDITED", txId: fence.transactionId };
      }

      return { kind: "ABORTED" };
    });
  }

  private async transitionToCompensating(
    saga: TransferSaga,
    reason: string,
  ): Promise<TransferSaga> {
    return this.cluster.coord.$transaction(async (tx) => {
      const updated = await tx.transferSaga.update({
        where: { id: saga.id },
        data: {
          status: "COMPENSATING",
          lastError: reason.slice(0, 500),
          lockedUntil: null,
          nextRetryAt: new Date(),
          version: { increment: 1 },
        },
      });
      await tx.sagaStepLog.create({
        data: {
          sagaId: saga.id,
          fromStatus: saga.status,
          toStatus: "COMPENSATING",
          detail: reason.slice(0, 500),
        },
      });
      return updated;
    });
  }

  private async executeSettleStep(
    saga: TransferSaga,
    faultInjector?: SagaFaultInjector,
  ): Promise<TransferSaga> {
    const sourceShard = this.cluster.getShard(saga.sourceShard);
    const settleKey = `saga:${saga.id}:settle`;

    try {
      await faultInjector?.beforeSettle?.(saga);

      const settleTxId = await sourceShard.$transaction(async (tx) => {
        const existing = await tx.transaction.findUnique({
          where: {
            userId_idempotencyKey: {
              userId: saga.userId,
              idempotencyKey: settleKey,
            },
          },
          select: { id: true },
        });
        if (existing) {
          return existing.id;
        }

        const wallets = await tx.$queryRaw<LockedWalletRow[]>`
          SELECT "id", "userId", "currency", "balance", "reservedBalance"
          FROM "Wallet"
          WHERE "id" = ${saga.sourceWalletId}::uuid
          FOR UPDATE
        `;
        const source = wallets[0];
        if (!source) {
          throw new Error("Source wallet missing during settle");
        }

        const released = await tx.wallet.updateMany({
          where: {
            id: source.id,
            reservedBalance: { gte: saga.amount },
          },
          data: {
            reservedBalance: { decrement: saga.amount },
          },
        });

        if (released.count !== 1) {
          throw new Error("Source reserved balance insufficient during settle");
        }

        const txId = randomUUID();
        await tx.transaction.create({
          data: {
            id: txId,
            userId: saga.userId,
            type: "TRANSFER",
            kind: "CROSS_SHARD_SETTLE",
            status: "COMPLETED",
            amount: saga.amount,
            currency: saga.currency,
            sourceWalletId: saga.sourceWalletId,
            destinationWalletId: saga.destinationWalletId,
            sagaId: saga.id,
            idempotencyKey: settleKey,
            requestHash: saga.requestHash,
          },
        });

        const entries = buildCrossShardSettleEntries(
          txId,
          saga.sourceWalletId,
          saga.amount,
        );
        await tx.ledgerEntry.createMany({ data: entries });

        await tx.outboxEvent.create({
          data: {
            id: randomUUID(),
            aggregateType: "TransferSaga",
            aggregateId: saga.id,
            eventType: "TRANSFER_SETTLE_COMMITTED",
            sequence: 4,
            payload: {
              sagaId: saga.id,
              transactionId: txId,
              shardId: saga.sourceShard,
              sourceWalletId: saga.sourceWalletId,
              amountPaise: saga.amount.toString(),
            },
          },
        });

        return txId;
      });

      await faultInjector?.afterSettleBeforeComplete?.(saga);

      const completed = await this.cluster.coord.$transaction(async (tx) => {
        const next = await tx.transferSaga.update({
          where: { id: saga.id },
          data: {
            status: "COMPLETED",
            sourceSettleTxId: settleTxId,
            completedAt: new Date(),
            lastError: null,
            lockedUntil: null,
            version: { increment: 1 },
          },
        });

        await tx.sagaStepLog.create({
          data: {
            sagaId: saga.id,
            fromStatus: "CREDIT_CONFIRMED",
            toStatus: "COMPLETED",
            detail: `Source reservation settled on ${saga.sourceShard} (tx=${settleTxId})`,
          },
        });

        await tx.outboxEvent.create({
          data: {
            id: randomUUID(),
            aggregateType: "TransferSaga",
            aggregateId: saga.id,
            eventType: "TRANSFER_SAGA_COMPLETED",
            sequence: 5,
            payload: {
              sagaId: saga.id,
              sourceWalletId: saga.sourceWalletId,
              destinationWalletId: saga.destinationWalletId,
              sourceShard: saga.sourceShard,
              destinationShard: saga.destinationShard,
              amountPaise: saga.amount.toString(),
              sourceReserveTxId: saga.sourceReserveTxId,
              destinationCreditTxId: saga.destinationCreditTxId,
              sourceSettleTxId: settleTxId,
            },
          },
        });

        await this.syncIdempotencyResponse(tx, next);
        return next;
      });

      await this.redis.invalidateWalletBalance(
        saga.sourceWalletId,
        saga.destinationWalletId,
      );
      return completed;
    } catch (error) {
      const errMsg = error instanceof Error ? error.message : String(error);
      const nextRetryCount = saga.retryCount + 1;
      const backoffMs = Math.min(30_000, this.baseRetryDelayMs * 2 ** nextRetryCount);

      return this.cluster.coord.$transaction(async (tx) => {
        const updated = await tx.transferSaga.update({
          where: { id: saga.id },
          data: {
            retryCount: nextRetryCount,
            nextRetryAt: new Date(Date.now() + backoffMs),
            lockedUntil: null,
            lastError: errMsg.slice(0, 500),
            version: { increment: 1 },
          },
        });
        await tx.sagaStepLog.create({
          data: {
            sagaId: saga.id,
            fromStatus: "CREDIT_CONFIRMED",
            toStatus: "CREDIT_CONFIRMED",
            detail: `Settle retry ${nextRetryCount}: ${errMsg.slice(0, 250)}`,
          },
        });
        return updated;
      });
    }
  }

  private async executeCompensateStep(
    saga: TransferSaga,
    faultInjector?: SagaFaultInjector,
  ): Promise<TransferSaga> {
    const sourceShard = this.cluster.getShard(saga.sourceShard);
    const compKey = `saga:${saga.id}:compensate`;

    try {
      await faultInjector?.beforeCompensate?.(saga);

      const compTxId = await sourceShard.$transaction(async (tx) => {
        const existing = await tx.transaction.findUnique({
          where: {
            userId_idempotencyKey: {
              userId: saga.userId,
              idempotencyKey: compKey,
            },
          },
          select: { id: true },
        });
        if (existing) {
          return existing.id;
        }

        const wallets = await tx.$queryRaw<LockedWalletRow[]>`
          SELECT "id", "userId", "currency", "balance", "reservedBalance"
          FROM "Wallet"
          WHERE "id" = ${saga.sourceWalletId}::uuid
          FOR UPDATE
        `;
        const source = wallets[0];
        if (!source) {
          throw new Error("Source wallet missing during compensation");
        }

        const refunded = await tx.wallet.updateMany({
          where: {
            id: source.id,
            reservedBalance: { gte: saga.amount },
          },
          data: {
            reservedBalance: { decrement: saga.amount },
            balance: { increment: saga.amount },
          },
        });

        if (refunded.count !== 1) {
          throw new Error("Source reserved balance insufficient during compensation");
        }

        const txId = randomUUID();
        await tx.transaction.create({
          data: {
            id: txId,
            userId: saga.userId,
            type: "TRANSFER",
            kind: "CROSS_SHARD_COMPENSATION",
            status: "COMPENSATED",
            amount: saga.amount,
            currency: saga.currency,
            sourceWalletId: saga.sourceWalletId,
            destinationWalletId: saga.destinationWalletId,
            sagaId: saga.id,
            idempotencyKey: compKey,
            requestHash: saga.requestHash,
          },
        });

        const entries = buildCrossShardCompensationEntries(
          txId,
          saga.sourceWalletId,
          saga.amount,
        );
        await tx.ledgerEntry.createMany({ data: entries });

        await tx.outboxEvent.create({
          data: {
            id: randomUUID(),
            aggregateType: "TransferSaga",
            aggregateId: saga.id,
            eventType: "TRANSFER_COMPENSATION_COMMITTED",
            sequence: 4,
            payload: {
              sagaId: saga.id,
              transactionId: txId,
              shardId: saga.sourceShard,
              sourceWalletId: saga.sourceWalletId,
              amountPaise: saga.amount.toString(),
            },
          },
        });

        return txId;
      });

      await faultInjector?.afterCompensateBeforeMark?.(saga);

      const compensated = await this.cluster.coord.$transaction(async (tx) => {
        const next = await tx.transferSaga.update({
          where: { id: saga.id },
          data: {
            status: "COMPENSATED",
            compensationTxId: compTxId,
            completedAt: new Date(),
            lockedUntil: null,
            version: { increment: 1 },
          },
        });

        await tx.sagaStepLog.create({
          data: {
            sagaId: saga.id,
            fromStatus: "COMPENSATING",
            toStatus: "COMPENSATED",
            detail: `Compensated source reservation on ${saga.sourceShard} (tx=${compTxId})`,
          },
        });

        await tx.outboxEvent.create({
          data: {
            id: randomUUID(),
            aggregateType: "TransferSaga",
            aggregateId: saga.id,
            eventType: "TRANSFER_SAGA_COMPENSATED",
            sequence: 5,
            payload: {
              sagaId: saga.id,
              sourceWalletId: saga.sourceWalletId,
              destinationWalletId: saga.destinationWalletId,
              amountPaise: saga.amount.toString(),
              compensationTxId: compTxId,
              reason: saga.lastError,
            },
          },
        });

        await this.syncIdempotencyResponse(tx, next);
        return next;
      });

      await this.redis.invalidateWalletBalance(saga.sourceWalletId);
      return compensated;
    } catch (error) {
      const errMsg = error instanceof Error ? error.message : String(error);
      const nextRetryCount = saga.retryCount + 1;
      const backoffMs = Math.min(30_000, this.baseRetryDelayMs * 2 ** nextRetryCount);

      return this.cluster.coord.$transaction(async (tx) => {
        const updated = await tx.transferSaga.update({
          where: { id: saga.id },
          data: {
            retryCount: nextRetryCount,
            nextRetryAt: new Date(Date.now() + backoffMs),
            lockedUntil: null,
            lastError: errMsg.slice(0, 500),
            version: { increment: 1 },
          },
        });
        await tx.sagaStepLog.create({
          data: {
            sagaId: saga.id,
            fromStatus: "COMPENSATING",
            toStatus: "COMPENSATING",
            detail: `Compensation retry ${nextRetryCount}: ${errMsg.slice(0, 250)}`,
          },
        });
        return updated;
      });
    }
  }

  private async syncIdempotencyResponse(
    tx: CoordPrisma.TransactionClient,
    saga: TransferSaga,
  ): Promise<void> {
    const externalStatus =
      saga.status === "COMPLETED"
        ? "COMPLETED"
        : saga.status === "COMPENSATED"
          ? "COMPENSATED"
          : "FAILED";

    const responsePayload = {
      message:
        saga.status === "COMPLETED"
          ? "Cross-shard transfer completed"
          : "Cross-shard transfer compensated",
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

    await tx.idempotencyRecord.updateMany({
      where: {
        userId: saga.userId,
        idempotencyKey: saga.idempotencyKey,
      },
      data: {
        status: "COMPLETED",
        httpStatus: 202,
        responsePayload: responsePayload as CoordPrisma.InputJsonValue,
      },
    });
  }

  private async releaseLock(sagaId: string): Promise<void> {
    await this.cluster.coord.transferSaga.updateMany({
      where: { id: sagaId },
      data: { lockedUntil: null },
    });
  }
}
