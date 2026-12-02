import type { CoordinatorPrismaClient, ShardPrismaClient } from "../db/clients.js";
import type { RedisCoordination } from "../cache/redis.js";

export type OutboxDbClient = CoordinatorPrismaClient | ShardPrismaClient;

export interface OutboxPublishStats {
  claimed: number;
  published: number;
  failed: number;
}

export interface IncomingDomainEvent {
  eventId: string;
  aggregateType: string;
  aggregateId: string;
  eventType: string;
  sequence: number;
  payload: Record<string, unknown>;
}

export type ConsumeOutcome = "APPLIED" | "DUPLICATE" | "REORDERED_IGNORED";

interface ClaimedOutboxRow {
  id: string;
  aggregateType: string;
  aggregateId: string;
  eventType: string;
  sequence: number;
  payload: unknown;
  attempts: number;
}

const SAGA_STATUS_BY_EVENT: Record<string, string> = {
  TRANSFER_SAGA_INITIATED: "INITIATED",
  TRANSFER_RESERVE_COMMITTED: "DEBIT_RESERVED",
  TRANSFER_CREDIT_COMMITTED: "CREDIT_CONFIRMED",
  TRANSFER_SETTLE_COMMITTED: "COMPLETED",
  TRANSFER_SAGA_COMPLETED: "COMPLETED",
  TRANSFER_COMPENSATION_COMMITTED: "COMPENSATED",
  TRANSFER_SAGA_COMPENSATED: "COMPENSATED",
  TRANSFER_SAGA_FAILED: "FAILED",
};

export async function publishPendingOutboxEvents(
  db: OutboxDbClient,
  sourceName: string,
  redis: RedisCoordination,
  batchSize = 50,
  maxAttempts = 10,
): Promise<OutboxPublishStats> {
  // Claim a batch with SKIP LOCKED and a short lease so we don't hold DB locks
  // across Redis network I/O and multiple workers never race on the same row.
  const claimed = await db.$queryRaw<ClaimedOutboxRow[]>`
    WITH next_batch AS (
      SELECT "id"
      FROM "OutboxEvent"
      WHERE "status" = 'PENDING'::"OutboxStatus"
        AND "nextAttemptAt" <= NOW()
      ORDER BY "createdAt" ASC
      LIMIT ${batchSize}
      FOR UPDATE SKIP LOCKED
    )
    UPDATE "OutboxEvent" AS o
    SET "nextAttemptAt" = NOW() + INTERVAL '10 seconds'
    FROM next_batch
    WHERE o."id" = next_batch."id"
    RETURNING o."id", o."aggregateType", o."aggregateId", o."eventType", o."sequence", o."payload", o."attempts"
  `;

  if (claimed.length === 0) {
    return { claimed: 0, published: 0, failed: 0 };
  }

  let published = 0;
  let failed = 0;

  for (const row of claimed) {
    try {
      await redis.publishOutboxEvent({
        id: row.id,
        aggregateType: row.aggregateType,
        aggregateId: row.aggregateId,
        eventType: row.eventType,
        sequence: row.sequence,
        source: sourceName,
        payload: row.payload,
      });

      await db.$executeRaw`
        UPDATE "OutboxEvent"
        SET "status" = 'PUBLISHED'::"OutboxStatus",
            "publishedAt" = NOW(),
            "lastError" = NULL
        WHERE "id" = ${row.id}::uuid
      `;
      published++;
    } catch (error) {
      failed++;
      const nextAttemptCount = row.attempts + 1;
      const terminal = nextAttemptCount >= maxAttempts;
      const backoffSeconds = Math.min(60, 2 ** Math.min(nextAttemptCount, 6));
      const errMsg = error instanceof Error ? error.message : String(error);

      if (terminal) {
        await db.$executeRaw`
          UPDATE "OutboxEvent"
          SET "status" = 'FAILED'::"OutboxStatus",
              "attempts" = ${nextAttemptCount},
              "lastError" = ${errMsg.slice(0, 500)}
          WHERE "id" = ${row.id}::uuid
        `;
      } else {
        await db.$executeRaw`
          UPDATE "OutboxEvent"
          SET "attempts" = ${nextAttemptCount},
              "nextAttemptAt" = NOW() + (${backoffSeconds} * INTERVAL '1 second'),
              "lastError" = ${errMsg.slice(0, 500)}
          WHERE "id" = ${row.id}::uuid
        `;
      }
    }
  }

  return {
    claimed: claimed.length,
    published,
    failed,
  };
}

/**
 * Idempotent, reorder-safe event consumer backed by ProcessedEvent deduplication
 * and monotonic sequence checking on TransferProjection.
 */
export async function consumeDomainEvent(
  coord: CoordinatorPrismaClient,
  consumerName: string,
  event: IncomingDomainEvent,
): Promise<ConsumeOutcome> {
  return coord.$transaction(async (tx) => {
    const inserted = await tx.$queryRaw<Array<{ eventId: string }>>`
      INSERT INTO "ProcessedEvent" (
        "consumerName",
        "eventId",
        "aggregateId",
        "eventType",
        "sequence",
        "processedAt"
      )
      VALUES (
        ${consumerName},
        ${event.eventId}::uuid,
        ${event.aggregateId}::uuid,
        ${event.eventType},
        ${event.sequence},
        NOW()
      )
      ON CONFLICT ("consumerName", "eventId") DO NOTHING
      RETURNING "eventId"
    `;

    if (inserted.length === 0) {
      return "DUPLICATE";
    }

    const mappedStatus = SAGA_STATUS_BY_EVENT[event.eventType];
    if (!mappedStatus) {
      return "APPLIED";
    }

    const sagaId =
      typeof event.payload.sagaId === "string"
        ? event.payload.sagaId
        : event.aggregateId;
    const amountRaw = event.payload.amountPaise;
    const amount =
      typeof amountRaw === "string" || typeof amountRaw === "number"
        ? BigInt(amountRaw)
        : 0n;

    // Lock existing projection row if present to guard against out-of-order updates.
    const existingRows = await tx.$queryRaw<
      Array<{ sagaId: string; lastSequence: number; lastStatus: string; eventCount: number }>
    >`
      SELECT "sagaId", "lastSequence", "lastStatus", "eventCount"
      FROM "TransferProjection"
      WHERE "sagaId" = ${sagaId}::uuid
      FOR UPDATE
    `;

    const existing = existingRows[0];
    if (!existing) {
      await tx.transferProjection.create({
        data: {
          sagaId,
          lastSequence: event.sequence,
          lastStatus: mappedStatus,
          amount,
          eventCount: 1,
        },
      });
      return "APPLIED";
    }

    if (event.sequence <= existing.lastSequence) {
      await tx.transferProjection.update({
        where: { sagaId },
        data: { eventCount: { increment: 1 } },
      });
      return "REORDERED_IGNORED";
    }

    await tx.transferProjection.update({
      where: { sagaId },
      data: {
        lastSequence: event.sequence,
        lastStatus: mappedStatus,
        eventCount: { increment: 1 },
      },
    });
    return "APPLIED";
  });
}

export async function consumeRedisStreamBatch(
  coord: CoordinatorPrismaClient,
  redis: RedisCoordination,
  groupName = "wallet-projection-group",
  consumerName = "worker-1",
  batchSize = 50,
): Promise<{ received: number; applied: number; duplicates: number; reordered: number }> {
  await redis.ensureConsumerGroup(groupName);
  const messages = await redis.readStreamGroup(groupName, consumerName, batchSize);

  if (messages.length === 0) {
    return { received: 0, applied: 0, duplicates: 0, reordered: 0 };
  }

  let applied = 0;
  let duplicates = 0;
  let reordered = 0;
  const ackIds: string[] = [];

  for (const msg of messages) {
    if (!msg.eventId || !msg.aggregateId) {
      ackIds.push(msg.streamId);
      continue;
    }

    const outcome = await consumeDomainEvent(coord, groupName, {
      eventId: msg.eventId,
      aggregateType: msg.aggregateType,
      aggregateId: msg.aggregateId,
      eventType: msg.eventType,
      sequence: msg.sequence,
      payload: msg.payload,
    });

    if (outcome === "APPLIED") applied++;
    else if (outcome === "DUPLICATE") duplicates++;
    else reordered++;

    ackIds.push(msg.streamId);
  }

  await redis.ackStreamEvents(groupName, ackIds);

  return {
    received: messages.length,
    applied,
    duplicates,
    reordered,
  };
}
