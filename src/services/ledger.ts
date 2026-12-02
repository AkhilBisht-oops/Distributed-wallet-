import { createHash } from "node:crypto";

export type LedgerEntryDraft = {
  transactionId: string;
  walletId: string | null;
  accountCode: string;
  direction: "DEBIT" | "CREDIT";
  amount: bigint;
};

export function hashCanonicalRequest(payload: unknown): string {
  return createHash("sha256")
    .update(JSON.stringify(payload))
    .digest("hex");
}

/**
 * Verifies in-process before writing to PostgreSQL that a set of ledger entries
 * has at least two legs, strictly positive integer paise amounts, and zero net
 * imbalance (sum of debits equals sum of credits).
 */
export function assertBalancedEntries(entries: readonly LedgerEntryDraft[]): void {
  if (entries.length < 2) {
    throw new Error("Ledger transaction requires at least two entries");
  }

  let debitTotal = 0n;
  let creditTotal = 0n;

  for (const entry of entries) {
    if (entry.amount <= 0n) {
      throw new Error("Ledger entry amount must be positive integer paise");
    }
    if (entry.direction === "DEBIT") {
      debitTotal += entry.amount;
    } else {
      creditTotal += entry.amount;
    }
  }

  if (debitTotal !== creditTotal) {
    throw new Error(
      `Unbalanced ledger entries: debits=${debitTotal.toString()} credits=${creditTotal.toString()}`,
    );
  }
}

export function walletAccountCode(walletId: string): string {
  return `WALLET:${walletId}`;
}

export function reserveAccountCode(walletId: string): string {
  return `RESERVE:${walletId}`;
}

export const CLEARING_INR_ACCOUNT = "CLEARING_INR";
export const IN_TRANSIT_IN_ACCOUNT = "IN_TRANSIT_IN";
export const IN_TRANSIT_OUT_ACCOUNT = "IN_TRANSIT_OUT";

export function buildDepositEntries(
  transactionId: string,
  walletId: string,
  amount: bigint,
): LedgerEntryDraft[] {
  const entries: LedgerEntryDraft[] = [
    {
      transactionId,
      walletId: null,
      accountCode: CLEARING_INR_ACCOUNT,
      direction: "DEBIT",
      amount,
    },
    {
      transactionId,
      walletId,
      accountCode: walletAccountCode(walletId),
      direction: "CREDIT",
      amount,
    },
  ];
  assertBalancedEntries(entries);
  return entries;
}

export function buildWithdrawalEntries(
  transactionId: string,
  walletId: string,
  amount: bigint,
): LedgerEntryDraft[] {
  const entries: LedgerEntryDraft[] = [
    {
      transactionId,
      walletId,
      accountCode: walletAccountCode(walletId),
      direction: "DEBIT",
      amount,
    },
    {
      transactionId,
      walletId: null,
      accountCode: CLEARING_INR_ACCOUNT,
      direction: "CREDIT",
      amount,
    },
  ];
  assertBalancedEntries(entries);
  return entries;
}

export function buildSameShardTransferEntries(
  transactionId: string,
  sourceWalletId: string,
  destinationWalletId: string,
  amount: bigint,
): LedgerEntryDraft[] {
  const entries: LedgerEntryDraft[] = [
    {
      transactionId,
      walletId: sourceWalletId,
      accountCode: walletAccountCode(sourceWalletId),
      direction: "DEBIT",
      amount,
    },
    {
      transactionId,
      walletId: destinationWalletId,
      accountCode: walletAccountCode(destinationWalletId),
      direction: "CREDIT",
      amount,
    },
  ];
  assertBalancedEntries(entries);
  return entries;
}

export function buildCrossShardReserveEntries(
  transactionId: string,
  sourceWalletId: string,
  amount: bigint,
): LedgerEntryDraft[] {
  const entries: LedgerEntryDraft[] = [
    {
      transactionId,
      walletId: sourceWalletId,
      accountCode: walletAccountCode(sourceWalletId),
      direction: "DEBIT",
      amount,
    },
    {
      transactionId,
      walletId: sourceWalletId,
      accountCode: reserveAccountCode(sourceWalletId),
      direction: "CREDIT",
      amount,
    },
  ];
  assertBalancedEntries(entries);
  return entries;
}

export function buildCrossShardCreditEntries(
  transactionId: string,
  destinationWalletId: string,
  amount: bigint,
): LedgerEntryDraft[] {
  const entries: LedgerEntryDraft[] = [
    {
      transactionId,
      walletId: null,
      accountCode: IN_TRANSIT_IN_ACCOUNT,
      direction: "DEBIT",
      amount,
    },
    {
      transactionId,
      walletId: destinationWalletId,
      accountCode: walletAccountCode(destinationWalletId),
      direction: "CREDIT",
      amount,
    },
  ];
  assertBalancedEntries(entries);
  return entries;
}

export function buildCrossShardSettleEntries(
  transactionId: string,
  sourceWalletId: string,
  amount: bigint,
): LedgerEntryDraft[] {
  const entries: LedgerEntryDraft[] = [
    {
      transactionId,
      walletId: sourceWalletId,
      accountCode: reserveAccountCode(sourceWalletId),
      direction: "DEBIT",
      amount,
    },
    {
      transactionId,
      walletId: null,
      accountCode: IN_TRANSIT_OUT_ACCOUNT,
      direction: "CREDIT",
      amount,
    },
  ];
  assertBalancedEntries(entries);
  return entries;
}

export function buildCrossShardCompensationEntries(
  transactionId: string,
  sourceWalletId: string,
  amount: bigint,
): LedgerEntryDraft[] {
  const entries: LedgerEntryDraft[] = [
    {
      transactionId,
      walletId: sourceWalletId,
      accountCode: reserveAccountCode(sourceWalletId),
      direction: "DEBIT",
      amount,
    },
    {
      transactionId,
      walletId: sourceWalletId,
      accountCode: walletAccountCode(sourceWalletId),
      direction: "CREDIT",
      amount,
    },
  ];
  assertBalancedEntries(entries);
  return entries;
}
