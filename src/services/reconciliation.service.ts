import type { DatabaseCluster } from "../db/clients.js";

export interface BalanceMismatch {
  shardId: string;
  walletId: string;
  storedBalance: string;
  ledgerBalance: string;
  storedReservedBalance: string;
  ledgerReservedBalance: string;
}

export interface UnbalancedTransaction {
  shardId: string;
  transactionId: string;
  entryCount: number;
  debitTotal: string;
  creditTotal: string;
}

export interface IncompleteTransferIssue {
  sagaId: string;
  status: string;
  sourceShard: string;
  destinationShard: string;
  amountPaise: string;
  retryCount: number;
  maxRetries: number;
  updatedAt: string;
  lastError: string | null;
}

export interface StuckOutboxIssue {
  source: string;
  eventId: string;
  eventType: string;
  aggregateId: string;
  status: string;
  attempts: number;
  createdAt: string;
  lastError: string | null;
}

export interface ReconciliationReport {
  healthy: boolean;
  checkedAt: string;
  stuckThresholdSeconds: number;
  summary: {
    shardsChecked: number;
    walletsChecked: number;
    balanceMismatchCount: number;
    unbalancedTransactionCount: number;
    incompleteTransferCount: number;
    stuckOutboxCount: number;
    inTransitBalanced: boolean;
  };
  inTransitCheck: {
    totalInTransitOutCredits: string;
    totalInTransitInDebits: string;
    inFlightCreditConfirmedAmount: string;
    unexplainedDeltaPaise: string;
  };
  balanceMismatches: BalanceMismatch[];
  unbalancedTransactions: UnbalancedTransaction[];
  incompleteTransfers: IncompleteTransferIssue[];
  stuckOutboxEvents: StuckOutboxIssue[];
}

interface WalletAuditRow {
  walletId: string;
  storedBalance: bigint;
  ledgerBalance: bigint;
  storedReserved: bigint;
  ledgerReserved: bigint;
}

interface UnbalancedTxRow {
  transactionId: string;
  entryCount: bigint;
  debitTotal: bigint;
  creditTotal: bigint;
}

interface OutboxRow {
  id: string;
  eventType: string;
  aggregateId: string;
  status: string;
  attempts: number;
  createdAt: Date;
  lastError: string | null;
}

export class ReconciliationService {
  constructor(private readonly cluster: DatabaseCluster) {}

  async run(stuckThresholdSeconds = 60): Promise<ReconciliationReport> {
    const thresholdDate = new Date(Date.now() - stuckThresholdSeconds * 1000);

    const balanceMismatches: BalanceMismatch[] = [];
    const unbalancedTransactions: UnbalancedTransaction[] = [];
    const stuckOutboxEvents: StuckOutboxIssue[] = [];

    let walletsChecked = 0;
    let totalInTransitOutCredits = 0n;
    let totalInTransitInDebits = 0n;

    for (const [shardId, shard] of this.cluster.shards.entries()) {
      const [{ count }] = await shard.$queryRaw<Array<{ count: bigint }>>`
        SELECT COUNT(*)::bigint AS count FROM "Wallet"
      `;
      walletsChecked += Number(count);

      // Compare every wallet's stored balance and reservedBalance against
      // the immutable ledger entries.
      const mismatches = await shard.$queryRaw<WalletAuditRow[]>`
        WITH wallet_ledger AS (
          SELECT
            "walletId",
            COALESCE(
              SUM(CASE
                WHEN "accountCode" = 'WALLET:' || "walletId"::text AND "direction" = 'CREDIT' THEN "amount"
                WHEN "accountCode" = 'WALLET:' || "walletId"::text AND "direction" = 'DEBIT' THEN -"amount"
                ELSE 0
              END),
              0
            )::bigint AS ledger_balance,
            COALESCE(
              SUM(CASE
                WHEN "accountCode" = 'RESERVE:' || "walletId"::text AND "direction" = 'CREDIT' THEN "amount"
                WHEN "accountCode" = 'RESERVE:' || "walletId"::text AND "direction" = 'DEBIT' THEN -"amount"
                ELSE 0
              END),
              0
            )::bigint AS ledger_reserved
          FROM "LedgerEntry"
          WHERE "walletId" IS NOT NULL
          GROUP BY "walletId"
        )
        SELECT
          w."id"::text AS "walletId",
          w."balance"::bigint AS "storedBalance",
          COALESCE(wl.ledger_balance, 0)::bigint AS "ledgerBalance",
          w."reservedBalance"::bigint AS "storedReserved",
          COALESCE(wl.ledger_reserved, 0)::bigint AS "ledgerReserved"
        FROM "Wallet" w
        LEFT JOIN wallet_ledger wl ON wl."walletId" = w."id"
        WHERE w."balance" <> COALESCE(wl.ledger_balance, 0)
           OR w."reservedBalance" <> COALESCE(wl.ledger_reserved, 0)
           OR w."balance" < 0
           OR w."reservedBalance" < 0
      `;

      for (const row of mismatches) {
        balanceMismatches.push({
          shardId,
          walletId: row.walletId,
          storedBalance: row.storedBalance.toString(),
          ledgerBalance: row.ledgerBalance.toString(),
          storedReservedBalance: row.storedReserved.toString(),
          ledgerReservedBalance: row.ledgerReserved.toString(),
        });
      }

      // Check every transaction has >= 2 entries and debits == credits.
      const unbalanced = await shard.$queryRaw<UnbalancedTxRow[]>`
        SELECT
          t."id"::text AS "transactionId",
          COUNT(le."id")::bigint AS "entryCount",
          COALESCE(SUM(le."amount") FILTER (WHERE le."direction" = 'DEBIT'), 0)::bigint AS "debitTotal",
          COALESCE(SUM(le."amount") FILTER (WHERE le."direction" = 'CREDIT'), 0)::bigint AS "creditTotal"
        FROM "Transaction" t
        LEFT JOIN "LedgerEntry" le ON le."transactionId" = t."id"
        GROUP BY t."id"
        HAVING COUNT(le."id") < 2
            OR COALESCE(SUM(le."amount") FILTER (WHERE le."direction" = 'DEBIT'), 0)
            <> COALESCE(SUM(le."amount") FILTER (WHERE le."direction" = 'CREDIT'), 0)
      `;

      for (const row of unbalanced) {
        unbalancedTransactions.push({
          shardId,
          transactionId: row.transactionId,
          entryCount: Number(row.entryCount),
          debitTotal: row.debitTotal.toString(),
          creditTotal: row.creditTotal.toString(),
        });
      }

      // Sum IN_TRANSIT_OUT credits and IN_TRANSIT_IN debits on this shard.
      const [inTransit] = await shard.$queryRaw<
        Array<{ outNet: bigint; inNet: bigint }>
      >`
        SELECT
          COALESCE(
            SUM(CASE
              WHEN "accountCode" = 'IN_TRANSIT_OUT' AND "direction" = 'CREDIT' THEN "amount"
              WHEN "accountCode" = 'IN_TRANSIT_OUT' AND "direction" = 'DEBIT' THEN -"amount"
              ELSE 0
            END),
            0
          )::bigint AS "outNet",
          COALESCE(
            SUM(CASE
              WHEN "accountCode" = 'IN_TRANSIT_IN' AND "direction" = 'DEBIT' THEN "amount"
              WHEN "accountCode" = 'IN_TRANSIT_IN' AND "direction" = 'CREDIT' THEN -"amount"
              ELSE 0
            END),
            0
          )::bigint AS "inNet"
        FROM "LedgerEntry"
      `;
      totalInTransitOutCredits += inTransit?.outNet ?? 0n;
      totalInTransitInDebits += inTransit?.inNet ?? 0n;

      // Check stuck or failed outbox events on this shard.
      const shardOutbox = await shard.$queryRaw<OutboxRow[]>`
        SELECT "id"::text, "eventType", "aggregateId"::text, "status"::text, "attempts", "createdAt", "lastError"
        FROM "OutboxEvent"
        WHERE "status" = 'FAILED'::"OutboxStatus"
           OR ("status" = 'PENDING'::"OutboxStatus" AND "createdAt" <= ${thresholdDate})
        ORDER BY "createdAt" ASC
        LIMIT 200
      `;

      for (const evt of shardOutbox) {
        stuckOutboxEvents.push({
          source: shardId,
          eventId: evt.id,
          eventType: evt.eventType,
          aggregateId: evt.aggregateId,
          status: evt.status,
          attempts: evt.attempts,
          createdAt: evt.createdAt.toISOString(),
          lastError: evt.lastError,
        });
      }
    }

    // Check incomplete/stuck cross-shard sagas.
    const stuckSagas = await this.cluster.coord.transferSaga.findMany({
      where: {
        status: {
          in: [
            "INITIATED",
            "DEBIT_RESERVED",
            "CREDIT_PENDING",
            "CREDIT_CONFIRMED",
            "COMPENSATING",
          ],
        },
        OR: [
          { updatedAt: { lte: thresholdDate } },
          { retryCount: { gte: 5 } },
        ],
      },
      orderBy: { createdAt: "asc" },
      take: 200,
    });

    const incompleteTransfers: IncompleteTransferIssue[] = stuckSagas.map((s) => ({
      sagaId: s.id,
      status: s.status,
      sourceShard: s.sourceShard,
      destinationShard: s.destinationShard,
      amountPaise: s.amount.toString(),
      retryCount: s.retryCount,
      maxRetries: s.maxRetries,
      updatedAt: s.updatedAt.toISOString(),
      lastError: s.lastError,
    }));

    // Account for legitimate in-flight sagas in CREDIT_CONFIRMED state
    // (destination debited IN_TRANSIT_IN, source hasn't settled IN_TRANSIT_OUT yet).
    const inFlightConfirm = await this.cluster.coord.transferSaga.aggregate({
      where: { status: "CREDIT_CONFIRMED" },
      _sum: { amount: true },
    });
    const inFlightCreditConfirmedAmount = inFlightConfirm._sum.amount ?? 0n;
    const unexplainedDelta =
      totalInTransitInDebits - totalInTransitOutCredits - inFlightCreditConfirmedAmount;
    const inTransitBalanced = unexplainedDelta === 0n;

    // Check stuck/failed coordinator outbox events.
    const coordOutbox = await this.cluster.coord.$queryRaw<OutboxRow[]>`
      SELECT "id"::text, "eventType", "aggregateId"::text, "status"::text, "attempts", "createdAt", "lastError"
      FROM "OutboxEvent"
      WHERE "status" = 'FAILED'::"OutboxStatus"
         OR ("status" = 'PENDING'::"OutboxStatus" AND "createdAt" <= ${thresholdDate})
      ORDER BY "createdAt" ASC
      LIMIT 200
    `;

    for (const evt of coordOutbox) {
      stuckOutboxEvents.push({
        source: "coordinator",
        eventId: evt.id,
        eventType: evt.eventType,
        aggregateId: evt.aggregateId,
        status: evt.status,
        attempts: evt.attempts,
        createdAt: evt.createdAt.toISOString(),
        lastError: evt.lastError,
      });
    }

    const healthy =
      balanceMismatches.length === 0 &&
      unbalancedTransactions.length === 0 &&
      incompleteTransfers.length === 0 &&
      stuckOutboxEvents.length === 0 &&
      inTransitBalanced;

    return {
      healthy,
      checkedAt: new Date().toISOString(),
      stuckThresholdSeconds,
      summary: {
        shardsChecked: this.cluster.shards.size,
        walletsChecked,
        balanceMismatchCount: balanceMismatches.length,
        unbalancedTransactionCount: unbalancedTransactions.length,
        incompleteTransferCount: incompleteTransfers.length,
        stuckOutboxCount: stuckOutboxEvents.length,
        inTransitBalanced,
      },
      inTransitCheck: {
        totalInTransitOutCredits: totalInTransitOutCredits.toString(),
        totalInTransitInDebits: totalInTransitInDebits.toString(),
        inFlightCreditConfirmedAmount: inFlightCreditConfirmedAmount.toString(),
        unexplainedDeltaPaise: unexplainedDelta.toString(),
      },
      balanceMismatches,
      unbalancedTransactions,
      incompleteTransfers,
      stuckOutboxEvents,
    };
  }
}
