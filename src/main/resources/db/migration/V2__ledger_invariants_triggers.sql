-- LedgerPulse V2: Database-Enforced Double-Entry Zero-Sum & Immutability Triggers

-- 1. Deferred Zero-Sum Constraint Trigger:
-- Verified at COMMIT time for every inserted ledger_posting row.
-- Ensures per (journal_entry_id, currency): COUNT(*) >= 2 and SUM(DEBIT) == SUM(CREDIT).
CREATE OR REPLACE FUNCTION fn_verify_journal_entry_zero_sum()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
DECLARE
    v_count BIGINT;
    v_net   BIGINT;
BEGIN
    SELECT
        COUNT(*),
        COALESCE(SUM(CASE WHEN direction = 'DEBIT' THEN amount_minor ELSE -amount_minor END), 0)
    INTO v_count, v_net
    FROM ledger_postings
    WHERE journal_entry_id = NEW.journal_entry_id
      AND currency = NEW.currency;

    IF v_count < 2 OR v_net <> 0 THEN
        RAISE EXCEPTION 'Double-entry zero-sum invariant violated for journal_entry_id=%, currency=% (count=%, net=%)',
            NEW.journal_entry_id, NEW.currency, v_count, v_net
            USING ERRCODE = 'P0001';
    END IF;

    RETURN NULL;
END;
$$;

CREATE CONSTRAINT TRIGGER trg_ledger_postings_zero_sum
AFTER INSERT ON ledger_postings
DEFERRABLE INITIALLY DEFERRED
FOR EACH ROW
EXECUTE FUNCTION fn_verify_journal_entry_zero_sum();

-- 2. Strict Append-Only Immutability Triggers:
-- Unconditionally reject UPDATE or DELETE on ledger_postings and journal_entries.
CREATE OR REPLACE FUNCTION fn_reject_ledger_mutation()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
BEGIN
    RAISE EXCEPTION 'Ledger table % is strictly append-only and immutable; % is forbidden. Create a REVERSAL entry instead.',
        TG_TABLE_NAME, TG_OP
        USING ERRCODE = 'P0002';
END;
$$;

CREATE TRIGGER trg_ledger_postings_immutable
BEFORE UPDATE OR DELETE ON ledger_postings
FOR EACH ROW
EXECUTE FUNCTION fn_reject_ledger_mutation();

CREATE TRIGGER trg_journal_entries_immutable
BEFORE UPDATE OR DELETE ON journal_entries
FOR EACH ROW
EXECUTE FUNCTION fn_reject_ledger_mutation();
