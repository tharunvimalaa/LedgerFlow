-- Stage 1A: core reconciliation schema.
-- Append-only: never edit this file once applied; add a new version instead.
--
-- Tenant isolation: every child row carries tenant_id and references its parent through a
-- composite (tenant_id, id) foreign key, so a row can never link to another tenant's data.
-- Money: bigint minor units, strictly positive at input, USD only (ADR-0002).
-- Journal balance and immutability triggers are added in V3 (Stage 1B).

-- ---------------------------------------------------------------------------------------------
-- Shared formats (kept identical to dev.ledgerflow.domain.common.Identifiers)
--   source:        ^[a-z0-9][a-z0-9._-]{0,62}$
--   reference:     ^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$
--   operation key: ^[A-Za-z0-9][A-Za-z0-9._:/-]{0,255}$
-- ---------------------------------------------------------------------------------------------

-- ---------------------------------------------------------------------------------------------
-- Invoices
-- ---------------------------------------------------------------------------------------------
CREATE TABLE invoices (
    id               uuid        NOT NULL,
    tenant_id        text        NOT NULL REFERENCES tenants (id),
    source           text        NOT NULL,
    external_ref     text        NOT NULL,
    amount_minor     bigint      NOT NULL,
    currency         text        NOT NULL,
    issued_at        timestamptz NOT NULL,
    due_at           timestamptz,
    allocated_minor  bigint      NOT NULL DEFAULT 0,
    status           text        NOT NULL,
    version          bigint      NOT NULL DEFAULT 0,
    payload_hash     bytea       NOT NULL,
    created_at       timestamptz NOT NULL DEFAULT now(),

    CONSTRAINT invoices_pkey PRIMARY KEY (id),
    CONSTRAINT invoices_tenant_id_key UNIQUE (tenant_id, id),
    CONSTRAINT invoices_identity_key UNIQUE (tenant_id, source, external_ref),
    CONSTRAINT invoices_source_format CHECK (source ~ '^[a-z0-9][a-z0-9._-]{0,62}$'),
    CONSTRAINT invoices_external_ref_format CHECK (external_ref ~ '^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$'),
    CONSTRAINT invoices_amount_positive CHECK (amount_minor > 0),
    CONSTRAINT invoices_currency_usd CHECK (currency = 'USD'),
    CONSTRAINT invoices_due_after_issue CHECK (due_at IS NULL OR due_at >= issued_at),
    CONSTRAINT invoices_allocation_bounds CHECK (allocated_minor >= 0 AND allocated_minor <= amount_minor),
    CONSTRAINT invoices_status_consistent CHECK (
        (status = 'OPEN'           AND allocated_minor = 0) OR
        (status = 'PARTIALLY_PAID' AND allocated_minor > 0 AND allocated_minor < amount_minor) OR
        (status = 'PAID'           AND allocated_minor = amount_minor)),
    CONSTRAINT invoices_version_nonnegative CHECK (version >= 0),
    CONSTRAINT invoices_payload_hash_sha256 CHECK (octet_length(payload_hash) = 32)
);

-- Matching uses the full invoice identity (tenant, source, external_ref): served by invoices_identity_key.
-- References are never matched across sources.
CREATE INDEX invoices_tenant_status_idx ON invoices (tenant_id, status, id);

-- ---------------------------------------------------------------------------------------------
-- Payments: stable business identity (tenant + source + provider payment reference)
-- ---------------------------------------------------------------------------------------------
CREATE TABLE payments (
    id                    uuid        NOT NULL,
    tenant_id             text        NOT NULL REFERENCES tenants (id),
    source                text        NOT NULL,
    payment_ref           text        NOT NULL,
    invoice_source        text,
    invoice_ref           text,
    amount_minor          bigint      NOT NULL,
    currency              text        NOT NULL,
    unapplied_minor       bigint      NOT NULL,
    status                text        NOT NULL,
    reconciliation_state  text        NOT NULL,
    occurred_at           timestamptz NOT NULL,
    payload_hash          bytea       NOT NULL,
    version               bigint      NOT NULL DEFAULT 0,
    created_at            timestamptz NOT NULL DEFAULT now(),

    CONSTRAINT payments_pkey PRIMARY KEY (id),
    CONSTRAINT payments_tenant_id_key UNIQUE (tenant_id, id),
    CONSTRAINT payments_identity_key UNIQUE (tenant_id, source, payment_ref),
    CONSTRAINT payments_source_format CHECK (source ~ '^[a-z0-9][a-z0-9._-]{0,62}$'),
    CONSTRAINT payments_payment_ref_format CHECK (payment_ref ~ '^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$'),
    CONSTRAINT payments_invoice_ref_format CHECK (invoice_ref IS NULL OR invoice_ref ~ '^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$'),
    CONSTRAINT payments_invoice_source_format CHECK (invoice_source IS NULL OR invoice_source ~ '^[a-z0-9][a-z0-9._-]{0,62}$'),
    -- A source without a reference is meaningless. A reference without a source is "unqualified":
    -- stored as received, but never matched automatically.
    CONSTRAINT payments_invoice_source_needs_ref CHECK (invoice_source IS NULL OR invoice_ref IS NOT NULL),
    CONSTRAINT payments_amount_positive CHECK (amount_minor > 0),
    CONSTRAINT payments_currency_usd CHECK (currency = 'USD'),
    CONSTRAINT payments_unapplied_bounds CHECK (unapplied_minor >= 0 AND unapplied_minor <= amount_minor),
    CONSTRAINT payments_status_consistent CHECK (
        (status = 'UNAPPLIED'         AND unapplied_minor = amount_minor) OR
        (status = 'PARTIALLY_APPLIED' AND unapplied_minor > 0 AND unapplied_minor < amount_minor) OR
        (status = 'APPLIED'           AND unapplied_minor = 0)),
    CONSTRAINT payments_reconciliation_state_valid CHECK (
        reconciliation_state IN ('PENDING_EVALUATION', 'AWAITING_INVOICE', 'RECONCILED', 'NEEDS_REVIEW')),
    -- RECONCILED means nothing is left to apply; AWAITING_INVOICE requires a reference to wait for.
    CONSTRAINT payments_reconciled_fully_applied CHECK (reconciliation_state <> 'RECONCILED' OR unapplied_minor = 0),
    CONSTRAINT payments_awaiting_has_ref CHECK (
        reconciliation_state <> 'AWAITING_INVOICE' OR (invoice_source IS NOT NULL AND invoice_ref IS NOT NULL)),
    CONSTRAINT payments_version_nonnegative CHECK (version >= 0),
    CONSTRAINT payments_payload_hash_sha256 CHECK (octet_length(payload_hash) = 32)
);

-- Pending-match lookup: when an invoice arrives, find payments waiting for its reference.
CREATE INDEX payments_awaiting_invoice_idx ON payments (tenant_id, invoice_source, invoice_ref)
    WHERE reconciliation_state = 'AWAITING_INVOICE';

-- ---------------------------------------------------------------------------------------------
-- Payment ingest: transport event identity (tenant + source + event_id)
-- ---------------------------------------------------------------------------------------------
CREATE TABLE payment_ingest (
    id            uuid        NOT NULL,
    tenant_id     text        NOT NULL REFERENCES tenants (id),
    source        text        NOT NULL,
    event_id      text        NOT NULL,
    payment_ref    text        NOT NULL,
    invoice_source text,
    invoice_ref    text,
    amount_minor   bigint      NOT NULL,
    currency       text        NOT NULL,
    occurred_at    timestamptz NOT NULL,
    received_at   timestamptz NOT NULL DEFAULT now(),
    payload_hash  bytea       NOT NULL,
    status        text        NOT NULL,
    payment_id    uuid,
    result_code   text,

    CONSTRAINT payment_ingest_pkey PRIMARY KEY (id),
    CONSTRAINT payment_ingest_tenant_id_key UNIQUE (tenant_id, id),
    CONSTRAINT payment_ingest_event_key UNIQUE (tenant_id, source, event_id),
    CONSTRAINT payment_ingest_payment_fk FOREIGN KEY (tenant_id, payment_id) REFERENCES payments (tenant_id, id),
    CONSTRAINT payment_ingest_source_format CHECK (source ~ '^[a-z0-9][a-z0-9._-]{0,62}$'),
    CONSTRAINT payment_ingest_event_id_format CHECK (event_id ~ '^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$'),
    CONSTRAINT payment_ingest_payment_ref_format CHECK (payment_ref ~ '^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$'),
    CONSTRAINT payment_ingest_invoice_ref_format CHECK (invoice_ref IS NULL OR invoice_ref ~ '^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$'),
    CONSTRAINT payment_ingest_invoice_source_format CHECK (invoice_source IS NULL OR invoice_source ~ '^[a-z0-9][a-z0-9._-]{0,62}$'),
    CONSTRAINT payment_ingest_invoice_source_needs_ref CHECK (invoice_source IS NULL OR invoice_ref IS NOT NULL),
    CONSTRAINT payment_ingest_amount_positive CHECK (amount_minor > 0),
    CONSTRAINT payment_ingest_currency_usd CHECK (currency = 'USD'),
    CONSTRAINT payment_ingest_status_valid CHECK (status IN ('RECEIVED', 'PROCESSED', 'DUPLICATE_PAYMENT', 'CONFLICT')),
    -- Once evaluated, an event always points at the business payment it was resolved against.
    CONSTRAINT payment_ingest_resolved_has_payment CHECK (status = 'RECEIVED' OR payment_id IS NOT NULL),
    CONSTRAINT payment_ingest_resolved_has_result CHECK (status = 'RECEIVED' OR result_code IS NOT NULL),
    CONSTRAINT payment_ingest_payload_hash_sha256 CHECK (octet_length(payload_hash) = 32)
);

CREATE INDEX payment_ingest_payment_idx ON payment_ingest (tenant_id, payment_id);

-- ---------------------------------------------------------------------------------------------
-- Allocations: application of payment money to an invoice. Immutable.
-- ---------------------------------------------------------------------------------------------
CREATE TABLE allocations (
    id             uuid        NOT NULL,
    tenant_id      text        NOT NULL REFERENCES tenants (id),
    payment_id     uuid        NOT NULL,
    invoice_id     uuid        NOT NULL,
    amount_minor   bigint      NOT NULL,
    currency       text        NOT NULL,
    operation_key  text        NOT NULL,
    created_at     timestamptz NOT NULL DEFAULT now(),

    CONSTRAINT allocations_pkey PRIMARY KEY (id),
    CONSTRAINT allocations_operation_key UNIQUE (tenant_id, operation_key),
    CONSTRAINT allocations_payment_fk FOREIGN KEY (tenant_id, payment_id) REFERENCES payments (tenant_id, id),
    CONSTRAINT allocations_invoice_fk FOREIGN KEY (tenant_id, invoice_id) REFERENCES invoices (tenant_id, id),
    CONSTRAINT allocations_amount_positive CHECK (amount_minor > 0),
    CONSTRAINT allocations_currency_usd CHECK (currency = 'USD'),
    CONSTRAINT allocations_operation_key_format CHECK (operation_key ~ '^[A-Za-z0-9][A-Za-z0-9._:/-]{0,255}$')
);

CREATE INDEX allocations_invoice_idx ON allocations (tenant_id, invoice_id);
CREATE INDEX allocations_payment_idx ON allocations (tenant_id, payment_id);

-- ---------------------------------------------------------------------------------------------
-- Journal (double entry). Balance + immutability enforcement arrives in V3.
-- ---------------------------------------------------------------------------------------------
CREATE TABLE journal_transactions (
    id                  uuid        NOT NULL,
    tenant_id           text        NOT NULL REFERENCES tenants (id),
    operation_key       text        NOT NULL,
    kind                text        NOT NULL,
    currency            text        NOT NULL,
    reverses_journal_id uuid,
    created_at          timestamptz NOT NULL DEFAULT now(),

    CONSTRAINT journal_transactions_pkey PRIMARY KEY (id),
    CONSTRAINT journal_transactions_tenant_id_key UNIQUE (tenant_id, id),
    CONSTRAINT journal_transactions_operation_key UNIQUE (tenant_id, operation_key),
    CONSTRAINT journal_transactions_reverses_fk FOREIGN KEY (tenant_id, reverses_journal_id)
        REFERENCES journal_transactions (tenant_id, id),
    -- A journal can be compensated at most once.
    CONSTRAINT journal_transactions_single_reversal UNIQUE (tenant_id, reverses_journal_id),
    CONSTRAINT journal_transactions_operation_key_format CHECK (operation_key ~ '^[A-Za-z0-9][A-Za-z0-9._:/-]{0,255}$'),
    CONSTRAINT journal_transactions_kind_valid CHECK (
        kind IN ('INVOICE_ISSUED', 'PAYMENT_RECEIVED', 'ALLOCATION', 'COMPENSATION')),
    CONSTRAINT journal_transactions_currency_usd CHECK (currency = 'USD'),
    CONSTRAINT journal_transactions_compensation_links CHECK (
        (kind = 'COMPENSATION') = (reverses_journal_id IS NOT NULL)),
    CONSTRAINT journal_transactions_not_self_reversing CHECK (reverses_journal_id IS DISTINCT FROM id)
);

CREATE TABLE journal_lines (
    tenant_id     text     NOT NULL,
    journal_id    uuid     NOT NULL,
    line_no       smallint NOT NULL,
    account_code  text     NOT NULL,
    debit_minor   bigint   NOT NULL DEFAULT 0,
    credit_minor  bigint   NOT NULL DEFAULT 0,

    CONSTRAINT journal_lines_pkey PRIMARY KEY (journal_id, line_no),
    CONSTRAINT journal_lines_journal_fk FOREIGN KEY (tenant_id, journal_id)
        REFERENCES journal_transactions (tenant_id, id),
    CONSTRAINT journal_lines_line_no_positive CHECK (line_no >= 1),
    CONSTRAINT journal_lines_account_valid CHECK (
        account_code IN ('CASH', 'ACCOUNTS_RECEIVABLE', 'REVENUE', 'UNAPPLIED_RECEIPTS')),
    CONSTRAINT journal_lines_amounts_nonnegative CHECK (debit_minor >= 0 AND credit_minor >= 0),
    CONSTRAINT journal_lines_exactly_one_side CHECK ((debit_minor > 0) <> (credit_minor > 0))
);

CREATE INDEX journal_lines_tenant_account_idx ON journal_lines (tenant_id, account_code);

-- ---------------------------------------------------------------------------------------------
-- Reconciliation exceptions: items needing human review. Not part of the ledger.
-- ---------------------------------------------------------------------------------------------
CREATE TABLE reconciliation_exceptions (
    id             uuid        NOT NULL,
    tenant_id      text        NOT NULL REFERENCES tenants (id),
    payment_id     uuid,
    invoice_source text,
    invoice_ref    text,
    reason_code    text        NOT NULL,
    evidence_json  jsonb       NOT NULL,
    status         text        NOT NULL DEFAULT 'OPEN',
    operation_key  text        NOT NULL,
    created_at     timestamptz NOT NULL DEFAULT now(),
    resolved_at    timestamptz,

    CONSTRAINT reconciliation_exceptions_pkey PRIMARY KEY (id),
    CONSTRAINT reconciliation_exceptions_operation_key UNIQUE (tenant_id, operation_key),
    CONSTRAINT reconciliation_exceptions_payment_fk FOREIGN KEY (tenant_id, payment_id)
        REFERENCES payments (tenant_id, id),
    CONSTRAINT reconciliation_exceptions_reason_valid CHECK (reason_code IN (
        'MISSING_REFERENCE', 'UNQUALIFIED_REFERENCE', 'OVERPAYMENT', 'CONFLICTING_DUPLICATE')),
    CONSTRAINT reconciliation_exceptions_evidence_object CHECK (jsonb_typeof(evidence_json) = 'object'),
    CONSTRAINT reconciliation_exceptions_status_valid CHECK (status IN ('OPEN', 'RESOLVED')),
    CONSTRAINT reconciliation_exceptions_resolution_consistent CHECK (
        (status = 'RESOLVED') = (resolved_at IS NOT NULL)),
    CONSTRAINT reconciliation_exceptions_invoice_ref_format CHECK (
        invoice_ref IS NULL OR invoice_ref ~ '^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$'),
    CONSTRAINT reconciliation_exceptions_invoice_source_format CHECK (
        invoice_source IS NULL OR invoice_source ~ '^[a-z0-9][a-z0-9._-]{0,62}$'),
    CONSTRAINT reconciliation_exceptions_invoice_source_needs_ref CHECK (
        invoice_source IS NULL OR invoice_ref IS NOT NULL),
    CONSTRAINT reconciliation_exceptions_operation_key_format CHECK (
        operation_key ~ '^[A-Za-z0-9][A-Za-z0-9._:/-]{0,255}$')
);

-- At most one open exception per payment and reason.
CREATE UNIQUE INDEX reconciliation_exceptions_open_unique
    ON reconciliation_exceptions (tenant_id, payment_id, reason_code)
    WHERE status = 'OPEN' AND payment_id IS NOT NULL;
CREATE INDEX reconciliation_exceptions_listing_idx
    ON reconciliation_exceptions (tenant_id, reason_code, created_at, id);

-- ---------------------------------------------------------------------------------------------
-- Allocation integrity (database boundary, independent of Java):
--  1. allocations are immutable (no UPDATE/DELETE/TRUNCATE);
--  2. at commit, invoice.allocated_minor and payment.amount - unapplied must equal the sum of
--     their allocation rows. Combined with the CHECK bounds above this makes over-allocation
--     and counter drift impossible to commit.
-- ---------------------------------------------------------------------------------------------
CREATE FUNCTION ledger_reject_mutation() RETURNS trigger
    LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION '% on % is not allowed: rows are immutable', TG_OP, TG_TABLE_NAME
        USING ERRCODE = 'integrity_constraint_violation';
END;
$$;

CREATE TRIGGER allocations_immutable_row
    BEFORE UPDATE OR DELETE ON allocations
    FOR EACH ROW EXECUTE FUNCTION ledger_reject_mutation();
CREATE TRIGGER allocations_immutable_truncate
    BEFORE TRUNCATE ON allocations
    FOR EACH STATEMENT EXECUTE FUNCTION ledger_reject_mutation();

CREATE FUNCTION ledger_verify_invoice_allocation(p_invoice_id uuid) RETURNS void
    LANGUAGE plpgsql AS $$
DECLARE
    v_counter bigint;
    v_sum     numeric;
BEGIN
    SELECT allocated_minor INTO v_counter FROM invoices WHERE id = p_invoice_id;
    IF NOT FOUND THEN
        RETURN;
    END IF;
    SELECT coalesce(sum(amount_minor), 0) INTO v_sum FROM allocations WHERE invoice_id = p_invoice_id;
    IF v_sum <> v_counter THEN
        RAISE EXCEPTION 'invoice % allocated_minor % does not match allocation total %',
            p_invoice_id, v_counter, v_sum
            USING ERRCODE = 'check_violation', CONSTRAINT = 'invoices_allocation_matches_rows';
    END IF;
END;
$$;

CREATE FUNCTION ledger_verify_payment_allocation(p_payment_id uuid) RETURNS void
    LANGUAGE plpgsql AS $$
DECLARE
    v_applied numeric;
    v_sum     numeric;
BEGIN
    SELECT amount_minor - unapplied_minor INTO v_applied FROM payments WHERE id = p_payment_id;
    IF NOT FOUND THEN
        RETURN;
    END IF;
    SELECT coalesce(sum(amount_minor), 0) INTO v_sum FROM allocations WHERE payment_id = p_payment_id;
    IF v_sum <> v_applied THEN
        RAISE EXCEPTION 'payment % applied amount % does not match allocation total %',
            p_payment_id, v_applied, v_sum
            USING ERRCODE = 'check_violation', CONSTRAINT = 'payments_allocation_matches_rows';
    END IF;
END;
$$;

CREATE FUNCTION ledger_verify_allocation_trigger() RETURNS trigger
    LANGUAGE plpgsql AS $$
BEGIN
    IF TG_TABLE_NAME = 'allocations' THEN
        PERFORM ledger_verify_invoice_allocation(NEW.invoice_id);
        PERFORM ledger_verify_payment_allocation(NEW.payment_id);
    ELSIF TG_TABLE_NAME = 'invoices' THEN
        PERFORM ledger_verify_invoice_allocation(NEW.id);
    ELSIF TG_TABLE_NAME = 'payments' THEN
        PERFORM ledger_verify_payment_allocation(NEW.id);
    END IF;
    RETURN NULL;
END;
$$;

CREATE CONSTRAINT TRIGGER allocations_verify_totals
    AFTER INSERT ON allocations
    DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW EXECUTE FUNCTION ledger_verify_allocation_trigger();
CREATE CONSTRAINT TRIGGER invoices_verify_allocation_totals
    AFTER INSERT OR UPDATE OF allocated_minor ON invoices
    DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW EXECUTE FUNCTION ledger_verify_allocation_trigger();
CREATE CONSTRAINT TRIGGER payments_verify_allocation_totals
    AFTER INSERT OR UPDATE OF unapplied_minor, amount_minor ON payments
    DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW EXECUTE FUNCTION ledger_verify_allocation_trigger();

-- Identity columns of business records never change after insert.
-- One function per table: PL/pgSQL resolves NEW.<column> per row type, so they cannot be shared.
CREATE FUNCTION ledger_invoice_identity_immutable() RETURNS trigger
    LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.id <> OLD.id OR NEW.tenant_id <> OLD.tenant_id OR NEW.source <> OLD.source
        OR NEW.external_ref <> OLD.external_ref OR NEW.amount_minor <> OLD.amount_minor
        OR NEW.currency <> OLD.currency OR NEW.payload_hash <> OLD.payload_hash
        OR NEW.issued_at <> OLD.issued_at OR NEW.due_at IS DISTINCT FROM OLD.due_at THEN
        RAISE EXCEPTION 'invoice identity and amount are immutable' USING ERRCODE = 'integrity_constraint_violation';
    END IF;
    RETURN NEW;
END;
$$;

CREATE FUNCTION ledger_payment_identity_immutable() RETURNS trigger
    LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.id <> OLD.id OR NEW.tenant_id <> OLD.tenant_id OR NEW.source <> OLD.source
        OR NEW.payment_ref <> OLD.payment_ref OR NEW.amount_minor <> OLD.amount_minor
        OR NEW.currency <> OLD.currency OR NEW.payload_hash <> OLD.payload_hash
        OR NEW.invoice_source IS DISTINCT FROM OLD.invoice_source
        OR NEW.invoice_ref IS DISTINCT FROM OLD.invoice_ref OR NEW.occurred_at <> OLD.occurred_at THEN
        RAISE EXCEPTION 'payment identity and amount are immutable' USING ERRCODE = 'integrity_constraint_violation';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER invoices_identity_immutable BEFORE UPDATE ON invoices
    FOR EACH ROW EXECUTE FUNCTION ledger_invoice_identity_immutable();
CREATE TRIGGER payments_identity_immutable BEFORE UPDATE ON payments
    FOR EACH ROW EXECUTE FUNCTION ledger_payment_identity_immutable();
CREATE TRIGGER invoices_no_delete BEFORE DELETE ON invoices
    FOR EACH ROW EXECUTE FUNCTION ledger_reject_mutation();
CREATE TRIGGER payments_no_delete BEFORE DELETE ON payments
    FOR EACH ROW EXECUTE FUNCTION ledger_reject_mutation();
