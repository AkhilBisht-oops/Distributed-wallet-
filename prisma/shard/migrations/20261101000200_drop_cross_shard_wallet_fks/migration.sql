-- Drop foreign keys on Transaction.sourceWalletId and Transaction.destinationWalletId
-- because cross-shard transfers reference a counterparty wallet on another shard.
ALTER TABLE "Transaction" DROP CONSTRAINT IF EXISTS "Transaction_sourceWalletId_fkey";
ALTER TABLE "Transaction" DROP CONSTRAINT IF EXISTS "Transaction_destinationWalletId_fkey";
