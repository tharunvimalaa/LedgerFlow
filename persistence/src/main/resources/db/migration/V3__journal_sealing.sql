-- Stage 1B: database enforcement of double-entry journals.
-- Append-only: never edit this file once applied; add a new version instead.
--
-- Lifecycle of a journal, enforced here independently of Java:
--   1. INSERT the header unsealed (sealed_at, line_count, total_minor all NULL).
--   2. INSERT its lines (only allowed while the header is unsealed).
--   3. Seal: UPDATE journal_transactions SET sealed_at = now() WHERE id = ... AND sealed_at IS NULL.
--      A BEFORE UPDATE trigger validates the lines and computes line_count and total_minor.
--   4. COMMIT. A deferred constraint trigger rejects the commit if any new journal is unsealed.
-- After sealing: no UPDATE, DELETE or TRUNCATE of headers or lines, and no new lines.
-- Lines are never updated or deleted, even before sealing.

-- ---------------------------------------------------------------------------------------------
-- Upgrade safeguards (fail fast, before any change). V2 had no sealing, so journals written
-- under V2 were never validated for balance, line numbering or compensation inverse. Rather than
-- retroactively sealing unvalidated rows, the upgrade refuses to run and leaves the schema at V2.
-- Stage 1 databases are disposable: reset with `docker compose -f infra/compose.yaml down -v`.
-- ---------------------------------------------------------------------------------------------
DO $$
DECLARE
    v_journals bigint;
    v_lines    bigint;
    v_pairs    bigint;
BEGIN
    SELECT count(*) INTO v_journals FROM journal_transactions;
    SELECT count(*) INTO v_lines FROM journal_lines;
    IF v_journals > 0 OR v_lines > 0 THEN
        RAISE EXCEPTION 'V3 upgrade refused: % journal(s) and % journal line(s) were written under V2 without sealing validation. Reset the disposable database before migrating.',
            v_journals, v_lines
            USING ERRCODE = 'object_not_in_prerequisite_state';
    END IF;

    SELECT count(*) INTO v_pairs FROM (
        SELECT 1 FROM allocations GROUP BY tenant_id, payment_id, invoice_id HAVING count(*) > 1) d;
    IF v_pairs > 0 THEN
        RAISE EXCEPTION 'V3 upgrade refused: % (payment, invoice) pair(s) have more than one allocation, which violates the one-allocation-per-pair invariant. Reset the disposable database before migrating.',
            v_pairs
            USING ERRCODE = 'object_not_in_prerequisite_state';
    END IF;
END;
$$;

-- ---------------------------------------------------------------------------------------------
-- MVP invariant: a payment names one invoice, so at most one allocation per (payment, invoice).
-- Enforced on the business pair itself, so a different operation key cannot bypass it.
-- ---------------------------------------------------------------------------------------------
ALTER TABLE allocations
    ADD CONSTRAINT allocations_one_per_payment_invoice UNIQUE (tenant_id, payment_id, invoice_id);

ALTER TABLE journal_transactions
    ADD COLUMN sealed_at   timestamptz,
    ADD COLUMN line_count  integer,
    ADD COLUMN total_minor bigint,
    ADD CONSTRAINT journal_transactions_seal_consistent CHECK (
        (sealed_at IS NULL AND line_count IS NULL AND total_minor IS NULL) OR
        (sealed_at IS NOT NULL AND line_count >= 2 AND total_minor > 0));

COMMENT ON COLUMN journal_transactions.sealed_at IS
    'Set exactly once by sealing, after validation of balance, line count, numbering and compensation inverse.';

-- ---------------------------------------------------------------------------------------------
-- Header: must be inserted unsealed.
-- ---------------------------------------------------------------------------------------------
CREATE FUNCTION ledger_journal_before_insert() RETURNS trigger
    LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.sealed_at IS NOT NULL OR NEW.line_count IS NOT NULL OR NEW.total_minor IS NOT NULL THEN
        RAISE EXCEPTION 'journal % must be inserted unsealed; seal it after inserting its lines', NEW.id
            USING ERRCODE = 'integrity_constraint_violation';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER journal_transactions_insert_unsealed
    BEFORE INSERT ON journal_transactions
    FOR EACH ROW EXECUTE FUNCTION ledger_journal_before_insert();

-- ---------------------------------------------------------------------------------------------
-- Header: the only permitted UPDATE is sealing, which validates the journal.
-- The UPDATE itself takes the row lock, so concurrent sealers serialise; the loser sees
-- OLD.sealed_at already set and is rejected.
-- ---------------------------------------------------------------------------------------------
CREATE FUNCTION ledger_journal_seal() RETURNS trigger
    LANGUAGE plpgsql AS $$
DECLARE
    v_count     bigint;
    v_min       integer;
    v_max       integer;
    v_debits    numeric;  -- sum(bigint) is numeric in PostgreSQL: cannot overflow while aggregating
    v_credits   numeric;
    v_orig      record;
    v_inverse   bigint;
BEGIN
    IF OLD.sealed_at IS NOT NULL THEN
        RAISE EXCEPTION 'journal % is sealed and immutable', OLD.id
            USING ERRCODE = 'integrity_constraint_violation';
    END IF;
    IF NEW.sealed_at IS NULL THEN
        RAISE EXCEPTION 'the only permitted update of journal % is sealing it', OLD.id
            USING ERRCODE = 'integrity_constraint_violation';
    END IF;
    IF (NEW.id, NEW.tenant_id, NEW.operation_key, NEW.kind, NEW.currency, NEW.reverses_journal_id, NEW.created_at)
       IS DISTINCT FROM
       (OLD.id, OLD.tenant_id, OLD.operation_key, OLD.kind, OLD.currency, OLD.reverses_journal_id, OLD.created_at) THEN
        RAISE EXCEPTION 'sealing journal % must not change any other column', OLD.id
            USING ERRCODE = 'integrity_constraint_violation';
    END IF;

    SELECT count(*), min(line_no), max(line_no), coalesce(sum(debit_minor), 0), coalesce(sum(credit_minor), 0)
      INTO v_count, v_min, v_max, v_debits, v_credits
      FROM journal_lines
     WHERE tenant_id = NEW.tenant_id AND journal_id = NEW.id;

    IF v_count < 2 THEN
        RAISE EXCEPTION 'journal % has % line(s); at least two are required', NEW.id, v_count
            USING ERRCODE = 'check_violation', CONSTRAINT = 'journal_min_two_lines';
    END IF;
    -- line_no is unique per journal (primary key), so min = 1 and max = count means exactly 1..n.
    IF v_min <> 1 OR v_max <> v_count THEN
        RAISE EXCEPTION 'journal % line numbers must be contiguous 1..%; found %..%', NEW.id, v_count, v_min, v_max
            USING ERRCODE = 'check_violation', CONSTRAINT = 'journal_contiguous_lines';
    END IF;
    IF v_debits <> v_credits THEN
        RAISE EXCEPTION 'journal % is unbalanced: debits % <> credits %', NEW.id, v_debits, v_credits
            USING ERRCODE = 'check_violation', CONSTRAINT = 'journal_balanced';
    END IF;
    IF v_debits > 9223372036854775807 THEN
        RAISE EXCEPTION 'journal % total % exceeds the signed 64-bit range of Money', NEW.id, v_debits
            USING ERRCODE = 'numeric_value_out_of_range', CONSTRAINT = 'journal_total_in_range';
    END IF;

    IF NEW.kind = 'COMPENSATION' THEN
        SELECT kind, currency, sealed_at, line_count
          INTO v_orig
          FROM journal_transactions
         WHERE tenant_id = NEW.tenant_id AND id = NEW.reverses_journal_id
           FOR SHARE;
        IF NOT FOUND THEN
            RAISE EXCEPTION 'compensated journal % not found in tenant %', NEW.reverses_journal_id, NEW.tenant_id
                USING ERRCODE = 'foreign_key_violation';
        END IF;
        IF v_orig.sealed_at IS NULL THEN
            RAISE EXCEPTION 'journal % cannot compensate unsealed journal %', NEW.id, NEW.reverses_journal_id
                USING ERRCODE = 'check_violation', CONSTRAINT = 'journal_compensation_exact_inverse';
        END IF;
        IF v_orig.kind = 'COMPENSATION' THEN
            RAISE EXCEPTION 'compensation % cannot itself be compensated', NEW.reverses_journal_id
                USING ERRCODE = 'check_violation', CONSTRAINT = 'journal_compensation_exact_inverse';
        END IF;
        IF v_orig.currency <> NEW.currency OR v_orig.line_count <> v_count THEN
            RAISE EXCEPTION 'journal % is not the exact inverse of %', NEW.id, NEW.reverses_journal_id
                USING ERRCODE = 'check_violation', CONSTRAINT = 'journal_compensation_exact_inverse';
        END IF;
        SELECT count(*) INTO v_inverse
          FROM journal_lines c
          JOIN journal_lines o
            ON o.tenant_id = c.tenant_id
           AND o.journal_id = NEW.reverses_journal_id
           AND o.line_no = c.line_no
           AND o.account_code = c.account_code
           AND o.debit_minor = c.credit_minor
           AND o.credit_minor = c.debit_minor
         WHERE c.tenant_id = NEW.tenant_id AND c.journal_id = NEW.id;
        IF v_inverse <> v_count THEN
            RAISE EXCEPTION 'journal % is not the exact inverse of %: % of % lines match', NEW.id,
                NEW.reverses_journal_id, v_inverse, v_count
                USING ERRCODE = 'check_violation', CONSTRAINT = 'journal_compensation_exact_inverse';
        END IF;
    END IF;

    -- Derived values are computed here, never trusted from the caller.
    NEW.line_count := v_count;
    NEW.total_minor := v_debits::bigint;
    RETURN NEW;
END;
$$;

CREATE TRIGGER journal_transactions_seal
    BEFORE UPDATE ON journal_transactions
    FOR EACH ROW EXECUTE FUNCTION ledger_journal_seal();

-- ---------------------------------------------------------------------------------------------
-- Header: no unsealed journal may commit.
-- ---------------------------------------------------------------------------------------------
CREATE FUNCTION ledger_journal_require_sealed() RETURNS trigger
    LANGUAGE plpgsql AS $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM journal_transactions WHERE id = NEW.id AND sealed_at IS NOT NULL) THEN
        RAISE EXCEPTION 'journal % was not sealed before commit', NEW.id
            USING ERRCODE = 'check_violation', CONSTRAINT = 'journal_sealed_before_commit';
    END IF;
    RETURN NULL;
END;
$$;

CREATE CONSTRAINT TRIGGER journal_transactions_sealed_before_commit
    AFTER INSERT ON journal_transactions
    DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW EXECUTE FUNCTION ledger_journal_require_sealed();

-- ---------------------------------------------------------------------------------------------
-- Lines: insert only, and only into an unsealed journal. FOR SHARE on the header conflicts with
-- the sealing UPDATE's row lock, so a line insert and a seal of the same journal serialise.
-- ---------------------------------------------------------------------------------------------
CREATE FUNCTION ledger_journal_line_before_insert() RETURNS trigger
    LANGUAGE plpgsql AS $$
DECLARE
    v_sealed timestamptz;
BEGIN
    SELECT sealed_at INTO v_sealed
      FROM journal_transactions
     WHERE tenant_id = NEW.tenant_id AND id = NEW.journal_id
       FOR SHARE;
    IF FOUND AND v_sealed IS NOT NULL THEN
        RAISE EXCEPTION 'journal % is sealed; lines cannot be added', NEW.journal_id
            USING ERRCODE = 'integrity_constraint_violation';
    END IF;
    RETURN NEW;  -- if the header does not exist (in this tenant) the foreign key rejects the row
END;
$$;

CREATE TRIGGER journal_lines_insert_unsealed_only
    BEFORE INSERT ON journal_lines
    FOR EACH ROW EXECUTE FUNCTION ledger_journal_line_before_insert();

CREATE TRIGGER journal_lines_immutable_row
    BEFORE UPDATE OR DELETE ON journal_lines
    FOR EACH ROW EXECUTE FUNCTION ledger_reject_mutation();
CREATE TRIGGER journal_lines_immutable_truncate
    BEFORE TRUNCATE ON journal_lines
    FOR EACH STATEMENT EXECUTE FUNCTION ledger_reject_mutation();
CREATE TRIGGER journal_transactions_no_delete
    BEFORE DELETE ON journal_transactions
    FOR EACH ROW EXECUTE FUNCTION ledger_reject_mutation();
CREATE TRIGGER journal_transactions_no_truncate
    BEFORE TRUNCATE ON journal_transactions
    FOR EACH STATEMENT EXECUTE FUNCTION ledger_reject_mutation();
