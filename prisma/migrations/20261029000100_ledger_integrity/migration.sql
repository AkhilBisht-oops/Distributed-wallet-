
-- 1. Wallet balances must never be negative.
ALTER TABLE "Wallet"
ADD CONSTRAINT "Wallet_balance_nonnegative"
CHECK ("balance" >= 0);

-- 2. Every financial transaction must have a positive amount.
ALTER TABLE "Transaction"
ADD CONSTRAINT "Transaction_amount_positive"
CHECK ("amount" > 0);

-- 3. Ledger entries must have positive amounts.
ALTER TABLE "LedgerEntry"
ADD CONSTRAINT "LedgerEntry_amount_positive"
CHECK ("amount" > 0);

-- 4. Prevent modification or deletion of existing ledger entries.
CREATE OR REPLACE FUNCTION prevent_ledger_mutation()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
BEGIN
    RAISE EXCEPTION
        'Ledger entries are immutable; create a correcting transaction instead'
        USING ERRCODE = '23514';
END;
$$;

CREATE TRIGGER "LedgerEntry_immutable"
BEFORE UPDATE OR DELETE ON "LedgerEntry"
FOR EACH ROW
EXECUTE FUNCTION prevent_ledger_mutation();

-- 5. Verify the ledger balances before the transaction commits.
CREATE OR REPLACE FUNCTION check_transaction_ledger_balance()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
DECLARE
    tx_id UUID;
    entry_count BIGINT;
    debit_total NUMERIC;
    credit_total NUMERIC;
BEGIN
    IF TG_TABLE_NAME = 'Transaction' THEN
        tx_id := NEW."id";
    ELSE
        tx_id := NEW."transactionId";
    END IF;

    SELECT
        COUNT(*),
        COALESCE(
            SUM("amount") FILTER (WHERE "direction" = 'DEBIT'),
            0
        ),
        COALESCE(
            SUM("amount") FILTER (WHERE "direction" = 'CREDIT'),
            0
        )
    INTO entry_count, debit_total, credit_total
    FROM "LedgerEntry"
    WHERE "transactionId" = tx_id;

    IF entry_count < 2 OR debit_total <> credit_total THEN
        RAISE EXCEPTION
            'Transaction % has an invalid or unbalanced ledger',
            tx_id
            USING ERRCODE = '23514';
    END IF;

    RETURN NULL;
END;
$$;

-- This trigger catches transactions that have no ledger entries.
CREATE CONSTRAINT TRIGGER "Transaction_ledger_balanced"
AFTER INSERT ON "Transaction"
DEFERRABLE INITIALLY DEFERRED
FOR EACH ROW
EXECUTE FUNCTION check_transaction_ledger_balance();

-- This trigger validates ledger entries at transaction commit.
CREATE CONSTRAINT TRIGGER "LedgerEntry_ledger_balanced"
AFTER INSERT ON "LedgerEntry"
DEFERRABLE INITIALLY DEFERRED
FOR EACH ROW
EXECUTE FUNCTION check_transaction_ledger_balance();
