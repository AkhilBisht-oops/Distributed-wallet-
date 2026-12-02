import { randomUUID } from "node:crypto";
import { Prisma, type IdempotencyRecord } from "@prisma/coordinator-client";
import type { CoordinatorPrismaClient } from "../db/clients.js";

export type IdempotencyClaimResult =
  | { kind: "CLAIMED"; record: IdempotencyRecord }
  | { kind: "RECOVER"; record: IdempotencyRecord }
  | { kind: "REPLAY"; record: IdempotencyRecord }
  | { kind: "IN_FLIGHT"; record: IdempotencyRecord }
  | { kind: "CONFLICT" };

const DEFAULT_LEASE_MS = 15_000;

export async function claimIdempotency(
  coord: CoordinatorPrismaClient,
  params: {
    userId: string;
    idempotencyKey: string;
    requestHash: string;
    operationType: string;
    shardId: string;
    isCrossShard: boolean;
    transactionId?: string;
    leaseMs?: number;
  },
): Promise<IdempotencyClaimResult> {
  const transactionId = params.transactionId ?? randomUUID();
  const leaseMs = params.leaseMs ?? DEFAULT_LEASE_MS;
  const leaseExpiresAt = new Date(Date.now() + leaseMs);

  const inserted = await coord.$queryRaw<IdempotencyRecord[]>`
    INSERT INTO "IdempotencyRecord" (
      "id",
      "userId",
      "idempotencyKey",
      "requestHash",
      "operationType",
      "transactionId",
      "shardId",
      "isCrossShard",
      "status",
      "leaseExpiresAt",
      "createdAt",
      "updatedAt"
    )
    VALUES (
      ${randomUUID()}::uuid,
      ${params.userId}::uuid,
      ${params.idempotencyKey},
      ${params.requestHash},
      ${params.operationType},
      ${transactionId}::uuid,
      ${params.shardId},
      ${params.isCrossShard},
      'IN_PROGRESS'::"IdempotencyStatus",
      ${leaseExpiresAt},
      NOW(),
      NOW()
    )
    ON CONFLICT ("userId", "idempotencyKey") DO NOTHING
    RETURNING *
  `;

  if (inserted.length === 1) {
    return { kind: "CLAIMED", record: inserted[0]! };
  }

  const existing = await coord.idempotencyRecord.findUnique({
    where: {
      userId_idempotencyKey: {
        userId: params.userId,
        idempotencyKey: params.idempotencyKey,
      },
    },
  });

  if (!existing) {
    // Rare race where record was deleted mid-flight; retry once.
    return claimIdempotency(coord, params);
  }

  if (existing.requestHash !== params.requestHash) {
    return { kind: "CONFLICT" };
  }

  if (existing.status === "COMPLETED" || existing.status === "FAILED") {
    return { kind: "REPLAY", record: existing };
  }

  // Record is IN_PROGRESS: check if lease expired for crash recovery.
  const now = new Date();
  if (existing.leaseExpiresAt <= now) {
    const nextLease = new Date(Date.now() + leaseMs);
    const recovered = await coord.$queryRaw<IdempotencyRecord[]>`
      UPDATE "IdempotencyRecord"
      SET "leaseExpiresAt" = ${nextLease},
          "updatedAt" = NOW()
      WHERE "id" = ${existing.id}::uuid
        AND "status" = 'IN_PROGRESS'::"IdempotencyStatus"
        AND "leaseExpiresAt" <= NOW()
      RETURNING *
    `;

    if (recovered.length === 1) {
      return { kind: "RECOVER", record: recovered[0]! };
    }
  }

  return { kind: "IN_FLIGHT", record: existing };
}

export async function finalizeIdempotency(
  coord: CoordinatorPrismaClient,
  id: string,
  status: "COMPLETED" | "FAILED",
  httpStatus: number,
  responsePayload: Record<string, unknown>,
): Promise<void> {
  await coord.idempotencyRecord.update({
    where: { id },
    data: {
      status,
      httpStatus,
      responsePayload: responsePayload as Prisma.InputJsonValue,
    },
  });
}

export async function releaseIdempotency(
  coord: CoordinatorPrismaClient,
  id: string,
): Promise<void> {
  await coord.idempotencyRecord.deleteMany({
    where: {
      id,
      status: "IN_PROGRESS",
    },
  });
}
