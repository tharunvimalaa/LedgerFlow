-- Stage 1E.0: database-level enforcement of business journals and matching, and the restricted
-- runtime role (ADR-0008). Append-only: never edit this file once applied; add a new version instead.
--
-- What V5 enforces at commit, per row (index lookups only, never a table scan):
--   invoice        exactly one correct INVOICE_ISSUED journal, key invoice-issued/{source}/{ref}:
--                  sealed, same currency, not a compensation, exactly
--                  line 1 ACCOUNTS_RECEIVABLE debit = amount, line 2 REVENUE credit = amount
--   allocation     key allocation/{payment_id}/{invoice_id}; exactly one correct ALLOCATION journal
--                  under that key: line 1 UNAPPLIED_RECEIPTS debit = amount, line 2
--                  ACCOUNTS_RECEIVABLE credit = amount
--   journal        an INVOICE_ISSUED or ALLOCATION journal (or one using their key prefix) belongs
--                  to exactly that invoice or allocation, and is correct for it: no orphans, no
--                  second journal for one record under another key
-- And immediately, on insert:
--   allocation     only against the invoice the payment's own source-qualified reference names,
--                  in the same tenant and currency (matching integrity)
--   journal        kind and key prefix agree; no compensation of a business journal: an
--                  INVOICE_ISSUED or ALLOCATION journal, or a real payment receipt (a journal in the
--                  payment-received/ key space V4 requires, or one a delivery links to). No
--                  reversal workflow yet defines the effect on invoice and payment counters.
-- Inside a transaction, records and journals may be written in any order: the journal checks are
-- DEFERRABLE INITIALLY DEFERRED constraint triggers and run at commit.
--
-- V2 to V4 guards (sealing, counters, idempotency keys, immutability) are unchanged.

-- ---------------------------------------------------------------------------------------------
-- Prerequisite: the runtime role exists and is restricted. Roles are cluster objects created by
-- the bootstrap administrator (infra/db/bootstrap.sql), never by migrations.
-- ---------------------------------------------------------------------------------------------
DO $$
DECLARE
    v_role record;
BEGIN
    SELECT rolsuper, rolbypassrls, rolcreaterole, rolcreatedb, rolcanlogin INTO v_role
      FROM pg_roles WHERE rolname = 'ledgerflow_runtime';
    IF NOT FOUND THEN
        RAISE EXCEPTION 'V5 upgrade refused: role ledgerflow_runtime does not exist. Run infra/db/bootstrap.sql as the bootstrap administrator first.'
            USING ERRCODE = 'object_not_in_prerequisite_state';
    END IF;
    IF v_role.rolsuper OR v_role.rolbypassrls OR v_role.rolcreaterole OR v_role.rolcreatedb THEN
        RAISE EXCEPTION 'V5 upgrade refused: role ledgerflow_runtime must not be a superuser, bypass RLS, or create roles or databases.'
            USING ERRCODE = 'object_not_in_prerequisite_state';
    END IF;
    IF current_user = 'ledgerflow_runtime' OR current_user IN (
            SELECT m.rolname FROM pg_auth_members a
              JOIN pg_roles g ON g.oid = a.roleid
              JOIN pg_roles m ON m.oid = a.member
             WHERE g.rolname = 'ledgerflow_runtime') THEN
        RAISE EXCEPTION 'V5 upgrade refused: migrations must not run as the runtime role (%).', current_user
            USING ERRCODE = 'insufficient_privilege';
    END IF;
END;
$$;

-- ---------------------------------------------------------------------------------------------
-- Deterministic operation keys (the same as OperationKeys in Java).
-- ---------------------------------------------------------------------------------------------
CREATE FUNCTION ledger_issuance_key(p_source text, p_external_ref text) RETURNS text
    LANGUAGE sql IMMUTABLE STRICT AS $$ SELECT 'invoice-issued/' || p_source || '/' || p_external_ref $$;

CREATE FUNCTION ledger_allocation_key(p_payment_id uuid, p_invoice_id uuid) RETURNS text
    LANGUAGE sql IMMUTABLE STRICT AS $$ SELECT 'allocation/' || p_payment_id::text || '/' || p_invoice_id::text $$;

-- ---------------------------------------------------------------------------------------------
-- Problem finders: NULL when correct, otherwise a description. Shared by the commit-time
-- triggers and the upgrade safeguard, so both apply exactly the same rules.
-- ---------------------------------------------------------------------------------------------

-- The journal under p_key in p_tenant must be exactly a sealed two-line p_kind journal:
-- line 1 p_debit_account debit p_amount, line 2 p_credit_account credit p_amount.
CREATE FUNCTION ledger_business_journal_problem(p_tenant text, p_key text, p_kind text, p_currency text,
                                                p_debit_account text, p_credit_account text, p_amount bigint)
    RETURNS text LANGUAGE plpgsql STABLE AS $$
DECLARE
    v_journal record;
    v_lines   bigint;
    v_exact   bigint;
BEGIN
    SELECT id, kind, currency, reverses_journal_id, sealed_at INTO v_journal
      FROM journal_transactions WHERE tenant_id = p_tenant AND operation_key = p_key;
    IF NOT FOUND THEN
        RETURN format('no %s journal %s', p_kind, p_key);
    END IF;
    IF v_journal.kind <> p_kind OR v_journal.reverses_journal_id IS NOT NULL THEN
        RETURN format('journal %s has kind %s, expected %s', p_key, v_journal.kind, p_kind);
    END IF;
    IF v_journal.currency <> p_currency THEN
        RETURN format('journal %s is in %s, expected %s', p_key, v_journal.currency, p_currency);
    END IF;
    IF v_journal.sealed_at IS NULL THEN
        RETURN format('journal %s is not sealed', p_key);
    END IF;
    SELECT count(*),
           count(*) FILTER (WHERE (line_no = 1 AND account_code = p_debit_account
                                   AND debit_minor = p_amount AND credit_minor = 0)
                               OR (line_no = 2 AND account_code = p_credit_account
                                   AND credit_minor = p_amount AND debit_minor = 0))
      INTO v_lines, v_exact
      FROM journal_lines WHERE journal_id = v_journal.id AND tenant_id = p_tenant;
    IF v_lines <> 2 OR v_exact <> 2 THEN
        RETURN format('journal %s must be exactly line 1 %s debit %s and line 2 %s credit %s',
                      p_key, p_debit_account, p_amount, p_credit_account, p_amount);
    END IF;
    RETURN NULL;
END;
$$;

CREATE FUNCTION ledger_invoice_issuance_problem(p_tenant text, p_invoice_id uuid)
    RETURNS text LANGUAGE plpgsql STABLE AS $$
DECLARE
    v_invoice record;
BEGIN
    SELECT source, external_ref, amount_minor, currency INTO v_invoice
      FROM invoices WHERE tenant_id = p_tenant AND id = p_invoice_id;
    IF NOT FOUND THEN
        RETURN format('invoice %s not found in tenant %s', p_invoice_id, p_tenant);
    END IF;
    RETURN ledger_business_journal_problem(p_tenant, ledger_issuance_key(v_invoice.source, v_invoice.external_ref),
                                           'INVOICE_ISSUED', v_invoice.currency,
                                           'ACCOUNTS_RECEIVABLE', 'REVENUE', v_invoice.amount_minor);
END;
$$;

-- Matching integrity: the allocation links the payment only to the invoice its own
-- source-qualified reference names, in the same tenant and currency, under the deterministic key.
CREATE FUNCTION ledger_allocation_match_problem(p_tenant text, p_payment_id uuid, p_invoice_id uuid,
                                                p_currency text, p_operation_key text)
    RETURNS text LANGUAGE plpgsql STABLE AS $$
DECLARE
    v_payment record;
    v_invoice record;
BEGIN
    SELECT invoice_source, invoice_ref, currency INTO v_payment
      FROM payments WHERE tenant_id = p_tenant AND id = p_payment_id;
    IF NOT FOUND THEN
        RETURN format('payment %s not found in tenant %s', p_payment_id, p_tenant);
    END IF;
    SELECT source, external_ref, currency INTO v_invoice
      FROM invoices WHERE tenant_id = p_tenant AND id = p_invoice_id;
    IF NOT FOUND THEN
        RETURN format('invoice %s not found in tenant %s', p_invoice_id, p_tenant);
    END IF;
    IF v_payment.invoice_source IS NULL OR v_payment.invoice_ref IS NULL THEN
        RETURN format('payment %s has no source-qualified invoice reference', p_payment_id);
    END IF;
    IF v_payment.invoice_source <> v_invoice.source OR v_payment.invoice_ref <> v_invoice.external_ref THEN
        RETURN format('payment %s references %s/%s, not invoice %s (%s/%s)', p_payment_id,
                      v_payment.invoice_source, v_payment.invoice_ref, p_invoice_id, v_invoice.source,
                      v_invoice.external_ref);
    END IF;
    IF p_currency <> v_payment.currency OR p_currency <> v_invoice.currency THEN
        RETURN format('allocation currency %s differs from payment %s or invoice %s', p_currency,
                      v_payment.currency, v_invoice.currency);
    END IF;
    IF p_operation_key IS DISTINCT FROM ledger_allocation_key(p_payment_id, p_invoice_id) THEN
        RETURN format('allocation operation key %s must be %s', p_operation_key,
                      ledger_allocation_key(p_payment_id, p_invoice_id));
    END IF;
    RETURN NULL;
END;
$$;

CREATE FUNCTION ledger_allocation_problem(p_tenant text, p_allocation_id uuid)
    RETURNS text LANGUAGE plpgsql STABLE AS $$
DECLARE
    v_allocation record;
    v_problem    text;
BEGIN
    SELECT payment_id, invoice_id, amount_minor, currency, operation_key INTO v_allocation
      FROM allocations WHERE tenant_id = p_tenant AND id = p_allocation_id;
    IF NOT FOUND THEN
        RETURN format('allocation %s not found in tenant %s', p_allocation_id, p_tenant);
    END IF;
    v_problem := ledger_allocation_match_problem(p_tenant, v_allocation.payment_id, v_allocation.invoice_id,
                                                 v_allocation.currency, v_allocation.operation_key);
    IF v_problem IS NOT NULL THEN
        RETURN v_problem;
    END IF;
    RETURN ledger_business_journal_problem(p_tenant, v_allocation.operation_key, 'ALLOCATION',
                                           v_allocation.currency, 'UNAPPLIED_RECEIPTS', 'ACCOUNTS_RECEIVABLE',
                                           v_allocation.amount_minor);
END;
$$;

-- Every INVOICE_ISSUED or ALLOCATION journal, and every journal using their key prefixes, belongs
-- to the one invoice or allocation its key names, and is that record's correct journal.
CREATE FUNCTION ledger_journal_owner_problem(p_tenant text, p_journal_id uuid)
    RETURNS text LANGUAGE plpgsql STABLE AS $$
DECLARE
    v_journal record;
    v_parts   text[];
    v_owner   uuid;
    v_uuid    constant text := '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$';
BEGIN
    SELECT kind, operation_key INTO v_journal
      FROM journal_transactions WHERE tenant_id = p_tenant AND id = p_journal_id;
    IF NOT FOUND THEN
        RETURN format('journal %s not found in tenant %s', p_journal_id, p_tenant);
    END IF;
    v_parts := string_to_array(v_journal.operation_key, '/');

    IF v_journal.kind = 'INVOICE_ISSUED' OR v_journal.operation_key LIKE 'invoice-issued/%' THEN
        IF v_journal.kind <> 'INVOICE_ISSUED' OR cardinality(v_parts) <> 3 THEN
            RETURN format('journal %s (%s) misuses the invoice-issued key space', v_journal.operation_key, v_journal.kind);
        END IF;
        SELECT id INTO v_owner FROM invoices
         WHERE tenant_id = p_tenant AND source = v_parts[2] AND external_ref = v_parts[3];
        IF NOT FOUND OR ledger_issuance_key(v_parts[2], v_parts[3]) <> v_journal.operation_key THEN
            RETURN format('orphaned issuance journal %s: no such invoice in tenant %s', v_journal.operation_key, p_tenant);
        END IF;
        RETURN ledger_invoice_issuance_problem(p_tenant, v_owner);
    END IF;

    IF v_journal.kind = 'ALLOCATION' OR v_journal.operation_key LIKE 'allocation/%' THEN
        IF v_journal.kind <> 'ALLOCATION' OR cardinality(v_parts) <> 3
           OR v_parts[2] !~ v_uuid OR v_parts[3] !~ v_uuid THEN
            RETURN format('journal %s (%s) misuses the allocation key space', v_journal.operation_key, v_journal.kind);
        END IF;
        SELECT id INTO v_owner FROM allocations
         WHERE tenant_id = p_tenant AND payment_id = v_parts[2]::uuid AND invoice_id = v_parts[3]::uuid
           AND operation_key = v_journal.operation_key;
        IF NOT FOUND THEN
            RETURN format('orphaned allocation journal %s: no such allocation in tenant %s', v_journal.operation_key, p_tenant);
        END IF;
        RETURN ledger_allocation_problem(p_tenant, v_owner);
    END IF;

    RETURN NULL;
END;
$$;

-- A business journal: one whose effect is mirrored in invoice or payment counters, so a plain
-- compensation would leave them disagreeing with the ledger. Keyed lookups only.
CREATE FUNCTION ledger_is_business_journal(p_tenant text, p_journal_id uuid)
    RETURNS boolean LANGUAGE sql STABLE AS $$
    SELECT EXISTS (SELECT 1 FROM journal_transactions
                    WHERE tenant_id = p_tenant AND id = p_journal_id
                      AND (kind IN ('INVOICE_ISSUED', 'ALLOCATION') OR operation_key LIKE 'payment-received/%'))
        OR EXISTS (SELECT 1 FROM payment_ingest WHERE tenant_id = p_tenant AND journal_id = p_journal_id)
$$;

-- ---------------------------------------------------------------------------------------------
-- Upgrade safeguard: refuse, rather than repair or hide, existing data that V5 would reject.
-- One-time full checks; the commit-time triggers below only ever look at the rows they guard.
-- ---------------------------------------------------------------------------------------------
DO $$
DECLARE
    v_invoices     bigint;
    v_allocations  bigint;
    v_journals     bigint;
    v_compensated  bigint;
BEGIN
    SELECT count(*) INTO v_invoices FROM invoices
     WHERE ledger_invoice_issuance_problem(tenant_id, id) IS NOT NULL;
    SELECT count(*) INTO v_allocations FROM allocations
     WHERE ledger_allocation_problem(tenant_id, id) IS NOT NULL;
    SELECT count(*) INTO v_journals FROM journal_transactions
     WHERE (kind IN ('INVOICE_ISSUED', 'ALLOCATION') OR operation_key LIKE 'invoice-issued/%'
            OR operation_key LIKE 'allocation/%')
       AND ledger_journal_owner_problem(tenant_id, id) IS NOT NULL;
    SELECT count(*) INTO v_compensated FROM journal_transactions c
      JOIN journal_transactions o ON o.tenant_id = c.tenant_id AND o.id = c.reverses_journal_id
     WHERE ledger_is_business_journal(o.tenant_id, o.id);
    IF v_invoices > 0 OR v_allocations > 0 OR v_journals > 0 OR v_compensated > 0 THEN
        RAISE EXCEPTION 'V5 upgrade refused: % invoice(s) without their exact issuance journal, % allocation(s) without exact matching or journal, % orphaned or incorrect business journal(s), % compensation(s) of business journals. Reset the disposable database before migrating.',
            v_invoices, v_allocations, v_journals, v_compensated
            USING ERRCODE = 'object_not_in_prerequisite_state';
    END IF;
END;
$$;

-- ---------------------------------------------------------------------------------------------
-- Immediate checks on insert.
-- ---------------------------------------------------------------------------------------------
CREATE FUNCTION ledger_allocation_before_insert() RETURNS trigger
    LANGUAGE plpgsql AS $$
DECLARE
    v_problem text;
BEGIN
    v_problem := ledger_allocation_match_problem(NEW.tenant_id, NEW.payment_id, NEW.invoice_id, NEW.currency,
                                                 NEW.operation_key);
    IF v_problem IS NOT NULL THEN
        RAISE EXCEPTION 'allocation % refused: %', NEW.id, v_problem
            USING ERRCODE = 'check_violation', CONSTRAINT = 'allocations_match_payment_reference';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER allocations_match_payment_reference
    BEFORE INSERT ON allocations
    FOR EACH ROW EXECUTE FUNCTION ledger_allocation_before_insert();

CREATE FUNCTION ledger_journal_kind_before_insert() RETURNS trigger
    LANGUAGE plpgsql AS $$
BEGIN
    IF (NEW.kind = 'INVOICE_ISSUED') <> (NEW.operation_key LIKE 'invoice-issued/%')
       OR (NEW.kind = 'ALLOCATION') <> (NEW.operation_key LIKE 'allocation/%') THEN
        RAISE EXCEPTION 'journal % refused: kind % does not match operation key %', NEW.id, NEW.kind, NEW.operation_key
            USING ERRCODE = 'check_violation', CONSTRAINT = 'journal_business_key_matches_kind';
    END IF;
    IF NEW.kind = 'COMPENSATION' AND ledger_is_business_journal(NEW.tenant_id, NEW.reverses_journal_id) THEN
        RAISE EXCEPTION 'journal % refused: business journal % (issuance, allocation or payment receipt) cannot be compensated until a reversal workflow defines the effect on invoice and payment counters',
            NEW.id, NEW.reverses_journal_id
            USING ERRCODE = 'check_violation', CONSTRAINT = 'journal_no_business_compensation';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER journal_transactions_business_kind
    BEFORE INSERT ON journal_transactions
    FOR EACH ROW EXECUTE FUNCTION ledger_journal_kind_before_insert();

-- ---------------------------------------------------------------------------------------------
-- Commit-time (deferred) checks. Each looks only at its own row's invoice, allocation or journal.
-- ---------------------------------------------------------------------------------------------
CREATE FUNCTION ledger_invoice_require_issuance() RETURNS trigger
    LANGUAGE plpgsql AS $$
DECLARE
    v_problem text := ledger_invoice_issuance_problem(NEW.tenant_id, NEW.id);
BEGIN
    IF v_problem IS NOT NULL THEN
        RAISE EXCEPTION 'invoice % cannot commit: %', NEW.id, v_problem
            USING ERRCODE = 'check_violation', CONSTRAINT = 'invoice_has_exact_issuance_journal';
    END IF;
    RETURN NULL;
END;
$$;

CREATE CONSTRAINT TRIGGER invoices_require_issuance_journal
    AFTER INSERT ON invoices
    DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW EXECUTE FUNCTION ledger_invoice_require_issuance();

CREATE FUNCTION ledger_allocation_require_journal() RETURNS trigger
    LANGUAGE plpgsql AS $$
DECLARE
    v_problem text := ledger_allocation_problem(NEW.tenant_id, NEW.id);
BEGIN
    IF v_problem IS NOT NULL THEN
        RAISE EXCEPTION 'allocation % cannot commit: %', NEW.id, v_problem
            USING ERRCODE = 'check_violation', CONSTRAINT = 'allocation_has_exact_journal';
    END IF;
    RETURN NULL;
END;
$$;

CREATE CONSTRAINT TRIGGER allocations_require_journal
    AFTER INSERT ON allocations
    DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW EXECUTE FUNCTION ledger_allocation_require_journal();

CREATE FUNCTION ledger_journal_require_owner() RETURNS trigger
    LANGUAGE plpgsql AS $$
DECLARE
    v_problem text;
BEGIN
    IF NEW.kind IN ('INVOICE_ISSUED', 'ALLOCATION') THEN
        v_problem := ledger_journal_owner_problem(NEW.tenant_id, NEW.id);
        IF v_problem IS NOT NULL THEN
            RAISE EXCEPTION 'journal % cannot commit: %', NEW.id, v_problem
                USING ERRCODE = 'check_violation', CONSTRAINT = 'business_journal_has_owner';
        END IF;
    END IF;
    RETURN NULL;
END;
$$;

CREATE CONSTRAINT TRIGGER journal_transactions_require_owner
    AFTER INSERT ON journal_transactions
    DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW EXECUTE FUNCTION ledger_journal_require_owner();

-- ---------------------------------------------------------------------------------------------
-- Runtime privileges: the complete statement of what ledgerflow_runtime may do. Only rows can be
-- read and appended, plus the few columns each lifecycle is allowed to move. No DELETE,
-- TRUNCATE, REFERENCES, TRIGGER or MAINTAIN, and no access to flyway_schema_history. Tables are
-- owned by the migration role, so the runtime role can neither alter them nor disable triggers.
--
-- The list lives in one function so it is applied identically by this migration and by every
-- re-run of the bootstrap script, which first revokes everything the runtime role holds.
-- First it revokes every privilege on every relation in the schema (flyway_schema_history
-- included) from PUBLIC and the runtime role, so nothing granted by hand survives. A later
-- migration that adds a table replaces this function (CREATE OR REPLACE) and calls it again.
-- ---------------------------------------------------------------------------------------------
CREATE FUNCTION ledgerflow_apply_runtime_grants() RETURNS void
    LANGUAGE plpgsql AS $$
BEGIN
    REVOKE ALL ON ALL TABLES IN SCHEMA public FROM PUBLIC, ledgerflow_runtime;
    REVOKE ALL ON ALL SEQUENCES IN SCHEMA public FROM PUBLIC, ledgerflow_runtime;

    GRANT SELECT, INSERT ON tenants, invoices, payments, payment_ingest, payment_ingest_conflicts, allocations,
                            journal_transactions, journal_lines, reconciliation_exceptions
        TO ledgerflow_runtime;

    GRANT UPDATE (allocated_minor, status, version) ON invoices TO ledgerflow_runtime;
    GRANT UPDATE (unapplied_minor, status, reconciliation_state, version) ON payments TO ledgerflow_runtime;
    GRANT UPDATE (status, payment_id, journal_id, result_code) ON payment_ingest TO ledgerflow_runtime;
    GRANT UPDATE (sealed_at) ON journal_transactions TO ledgerflow_runtime;
END;
$$;

REVOKE ALL ON FUNCTION ledgerflow_apply_runtime_grants() FROM PUBLIC;

SELECT ledgerflow_apply_runtime_grants();
