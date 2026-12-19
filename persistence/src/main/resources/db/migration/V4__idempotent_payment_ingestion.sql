-- Stage 1C: transactional, idempotent payment ingestion (ADR-0006).
-- Append-only: never edit this file once applied; add a new version instead.
--
-- Identities (never mixed):
--   transport event   payment_ingest       UNIQUE (tenant_id, source, event_id)      V2
--   business payment  payments             UNIQUE (tenant_id, source, payment_ref)   V2
--   receipt journal   journal_transactions UNIQUE (tenant_id, operation_key)         V2
-- Lifecycle of an ingest row, enforced here independently of Java:
--   1. INSERT as RECEIVED (no payment, journal or result yet).
--   2. Resolve exactly once: UPDATE to PROCESSED, DUPLICATE_PAYMENT or CONFLICT. A BEFORE UPDATE
--      trigger checks the link to the business payment field by field (not only by hash) and, for
--      PROCESSED, the exact lines of its receipt journal.
--   3. Terminal: no UPDATE, DELETE or TRUNCATE. Identity and payload never change at any point.
-- Conflicting identity reuse is recorded in payment_ingest_conflicts (insert-only).

-- ---------------------------------------------------------------------------------------------
-- Upgrade safeguards (fail fast, before any change). V2 and V3 had no ingestion path, so nothing
-- written before V4 can have a valid ingestion history:
--   * ingest rows predate the canonical hashes added here and cannot be given a truthful business hash;
--   * payments have no accepted delivery, and their payload_hash is not a verified business hash;
--   * payment receipt journals have no payment delivered through ingestion.
-- Rather than inventing a history, the upgrade refuses and the schema stays at V3.
-- Stage 1 databases are disposable: reset with `docker compose -f infra/compose.yaml down -v`.
-- ---------------------------------------------------------------------------------------------
DO $$
DECLARE
    v_events   bigint;
    v_payments bigint;
    v_receipts bigint;
BEGIN
    SELECT count(*) INTO v_events FROM payment_ingest;
    IF v_events > 0 THEN
        RAISE EXCEPTION 'V4 upgrade refused: % payment_ingest row(s) were written before canonical hashing existed. Reset the disposable database before migrating.',
            v_events
            USING ERRCODE = 'object_not_in_prerequisite_state';
    END IF;

    SELECT count(*) INTO v_payments FROM payments;
    SELECT count(*) INTO v_receipts FROM journal_transactions
     WHERE kind = 'PAYMENT_RECEIVED' OR operation_key LIKE 'payment-received/%';
    IF v_payments > 0 OR v_receipts > 0 THEN
        RAISE EXCEPTION 'V4 upgrade refused: % payment(s) and % payment receipt journal(s) have no valid ingestion history. Reset the disposable database before migrating.',
            v_payments, v_receipts
            USING ERRCODE = 'object_not_in_prerequisite_state';
    END IF;
END;
$$;

-- ---------------------------------------------------------------------------------------------
-- payment_ingest: versioned hashes, envelope version, receipt journal link, outcome consistency.
--   payload_hash  (V2) = event hash: the whole submitted event except the receipt time
--   business_hash (V4) = business hash: the payment's immutable business fields only
-- ---------------------------------------------------------------------------------------------
ALTER TABLE payment_ingest
    ADD COLUMN schema_version smallint NOT NULL,
    ADD COLUMN hash_version   smallint NOT NULL,
    ADD COLUMN business_hash  bytea    NOT NULL,
    ADD COLUMN journal_id     uuid,
    ADD CONSTRAINT payment_ingest_schema_version_supported CHECK (schema_version = 1),
    ADD CONSTRAINT payment_ingest_hash_version_supported CHECK (hash_version = 1),
    ADD CONSTRAINT payment_ingest_business_hash_sha256 CHECK (octet_length(business_hash) = 32),
    ADD CONSTRAINT payment_ingest_journal_fk FOREIGN KEY (tenant_id, journal_id)
        REFERENCES journal_transactions (tenant_id, id),
    ADD CONSTRAINT payment_ingest_outcome_consistent CHECK (
        (status = 'RECEIVED'          AND payment_id IS NULL     AND journal_id IS NULL     AND result_code IS NULL) OR
        (status = 'PROCESSED'         AND payment_id IS NOT NULL AND journal_id IS NOT NULL AND result_code = 'PAYMENT_ACCEPTED') OR
        (status = 'DUPLICATE_PAYMENT' AND payment_id IS NOT NULL AND journal_id IS NULL     AND result_code = 'DUPLICATE_PAYMENT') OR
        (status = 'CONFLICT'          AND payment_id IS NOT NULL AND journal_id IS NULL     AND result_code = 'PAYMENT_CONFLICT'));

COMMENT ON COLUMN payment_ingest.payload_hash IS
    'Event hash (canonical form v<hash_version>): envelope, event_id and business fields; excludes received_at.';
COMMENT ON COLUMN payment_ingest.business_hash IS
    'Business hash (canonical form v<hash_version>): immutable payment fields; excludes event_id, envelope and received_at.';
COMMENT ON COLUMN payments.payload_hash IS
    'Business hash, canonical form v1 (ADR-0006), of the delivery that created the payment.';

-- One accepted delivery per business payment, and a receipt journal belongs to one delivery.
CREATE UNIQUE INDEX payment_ingest_one_accepted_per_payment
    ON payment_ingest (tenant_id, payment_id) WHERE status = 'PROCESSED';
CREATE UNIQUE INDEX payment_ingest_journal_unique
    ON payment_ingest (tenant_id, journal_id) WHERE journal_id IS NOT NULL;

-- ---------------------------------------------------------------------------------------------
-- payment_ingest lifecycle triggers
-- ---------------------------------------------------------------------------------------------
CREATE FUNCTION ledger_payment_ingest_before_insert() RETURNS trigger
    LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.status <> 'RECEIVED' THEN
        RAISE EXCEPTION 'payment event % must be inserted as RECEIVED and then resolved', NEW.event_id
            USING ERRCODE = 'integrity_constraint_violation';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER payment_ingest_insert_received
    BEFORE INSERT ON payment_ingest
    FOR EACH ROW EXECUTE FUNCTION ledger_payment_ingest_before_insert();

CREATE FUNCTION ledger_payment_ingest_resolve() RETURNS trigger
    LANGUAGE plpgsql AS $$
DECLARE
    v_payment     record;
    v_journal     record;
    v_same_fields boolean;
    v_same_hash   boolean;
BEGIN
    IF OLD.status <> 'RECEIVED' THEN
        RAISE EXCEPTION 'payment event % is resolved as % and immutable', OLD.id, OLD.status
            USING ERRCODE = 'integrity_constraint_violation';
    END IF;
    IF NEW.status = 'RECEIVED' THEN
        RAISE EXCEPTION 'the only permitted update of payment event % is resolving it', OLD.id
            USING ERRCODE = 'integrity_constraint_violation';
    END IF;
    IF (NEW.id, NEW.tenant_id, NEW.source, NEW.event_id, NEW.schema_version, NEW.payment_ref, NEW.invoice_source,
        NEW.invoice_ref, NEW.amount_minor, NEW.currency, NEW.occurred_at, NEW.received_at, NEW.payload_hash,
        NEW.business_hash, NEW.hash_version)
       IS DISTINCT FROM
       (OLD.id, OLD.tenant_id, OLD.source, OLD.event_id, OLD.schema_version, OLD.payment_ref, OLD.invoice_source,
        OLD.invoice_ref, OLD.amount_minor, OLD.currency, OLD.occurred_at, OLD.received_at, OLD.payload_hash,
        OLD.business_hash, OLD.hash_version) THEN
        RAISE EXCEPTION 'payment event % identity and payload are immutable', OLD.id
            USING ERRCODE = 'integrity_constraint_violation';
    END IF;

    -- The resolved payment must be this event's business payment (same tenant, source and reference).
    SELECT source, payment_ref, invoice_source, invoice_ref, amount_minor, currency, occurred_at, payload_hash
      INTO v_payment
      FROM payments WHERE tenant_id = NEW.tenant_id AND id = NEW.payment_id;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'payment event % resolved against payment % not found in tenant %', NEW.id, NEW.payment_id,
            NEW.tenant_id
            USING ERRCODE = 'foreign_key_violation', CONSTRAINT = 'payment_ingest_payment_fk';
    END IF;
    IF v_payment.source <> NEW.source OR v_payment.payment_ref <> NEW.payment_ref THEN
        RAISE EXCEPTION 'payment event % (%/%) resolved against a different business payment (%/%)', NEW.id,
            NEW.source, NEW.payment_ref, v_payment.source, v_payment.payment_ref
            USING ERRCODE = 'check_violation', CONSTRAINT = 'payment_ingest_resolved_same_payment';
    END IF;

    -- Compare the immutable business fields themselves (null-safe), and the hashes. A copied or forged
    -- hash cannot make different fields look identical, nor identical fields look conflicting.
    v_same_fields := NEW.invoice_source IS NOT DISTINCT FROM v_payment.invoice_source
                 AND NEW.invoice_ref    IS NOT DISTINCT FROM v_payment.invoice_ref
                 AND NEW.amount_minor   IS NOT DISTINCT FROM v_payment.amount_minor
                 AND NEW.currency       IS NOT DISTINCT FROM v_payment.currency
                 AND NEW.occurred_at    IS NOT DISTINCT FROM v_payment.occurred_at;
    v_same_hash := NEW.business_hash IS NOT DISTINCT FROM v_payment.payload_hash;
    IF NEW.status IN ('PROCESSED', 'DUPLICATE_PAYMENT') THEN
        IF NOT v_same_fields THEN
            RAISE EXCEPTION 'payment event % cannot be %: its business fields differ from payment %', NEW.id,
                NEW.status, NEW.payment_id
                USING ERRCODE = 'check_violation', CONSTRAINT = 'payment_ingest_resolution_matches_payment';
        END IF;
        IF NOT v_same_hash THEN
            RAISE EXCEPTION 'payment event % cannot be %: its business hash differs from payment % although the fields are equal',
                NEW.id, NEW.status, NEW.payment_id
                USING ERRCODE = 'check_violation', CONSTRAINT = 'payment_ingest_resolution_matches_payment';
        END IF;
    END IF;
    IF NEW.status = 'CONFLICT' THEN
        IF v_same_fields THEN
            RAISE EXCEPTION 'payment event % is not a conflict: its business fields equal payment %', NEW.id,
                NEW.payment_id
                USING ERRCODE = 'check_violation', CONSTRAINT = 'payment_ingest_resolution_matches_payment';
        END IF;
        IF v_same_hash THEN
            RAISE EXCEPTION 'payment event % has different business fields but the same business hash as payment %',
                NEW.id, NEW.payment_id
                USING ERRCODE = 'check_violation', CONSTRAINT = 'payment_ingest_resolution_matches_payment';
        END IF;
    END IF;

    -- An accepted delivery points at the sealed receipt journal of exactly this payment: two lines,
    -- CASH debit and UNAPPLIED_RECEIPTS credit, each for the payment amount. Balance alone is not enough.
    IF NEW.status = 'PROCESSED' THEN
        SELECT j.kind, j.operation_key, j.sealed_at, j.currency, j.reverses_journal_id,
               (SELECT count(*) FROM journal_lines l
                 WHERE l.tenant_id = j.tenant_id AND l.journal_id = j.id) AS lines,
               (SELECT count(*) FROM journal_lines l
                 WHERE l.tenant_id = j.tenant_id AND l.journal_id = j.id AND l.account_code = 'CASH'
                   AND l.debit_minor = v_payment.amount_minor AND l.credit_minor = 0) AS cash_debits,
               (SELECT count(*) FROM journal_lines l
                 WHERE l.tenant_id = j.tenant_id AND l.journal_id = j.id AND l.account_code = 'UNAPPLIED_RECEIPTS'
                   AND l.credit_minor = v_payment.amount_minor AND l.debit_minor = 0) AS unapplied_credits
          INTO v_journal
          FROM journal_transactions j WHERE j.tenant_id = NEW.tenant_id AND j.id = NEW.journal_id;
        IF NOT FOUND
           OR v_journal.kind <> 'PAYMENT_RECEIVED'
           OR v_journal.operation_key <> 'payment-received/' || NEW.source || '/' || NEW.payment_ref
           OR v_journal.sealed_at IS NULL
           OR v_journal.reverses_journal_id IS NOT NULL
           OR v_journal.currency <> v_payment.currency
           OR v_journal.lines <> 2 OR v_journal.cash_debits <> 1 OR v_journal.unapplied_credits <> 1 THEN
            RAISE EXCEPTION 'payment event % must reference the sealed PAYMENT_RECEIVED journal of payment %: exactly CASH debit and UNAPPLIED_RECEIPTS credit of %',
                NEW.id, NEW.payment_id, v_payment.amount_minor
                USING ERRCODE = 'check_violation', CONSTRAINT = 'payment_ingest_processed_has_receipt_journal';
        END IF;
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER payment_ingest_resolve_once
    BEFORE UPDATE ON payment_ingest
    FOR EACH ROW EXECUTE FUNCTION ledger_payment_ingest_resolve();
CREATE TRIGGER payment_ingest_no_delete
    BEFORE DELETE ON payment_ingest
    FOR EACH ROW EXECUTE FUNCTION ledger_reject_mutation();
CREATE TRIGGER payment_ingest_no_truncate
    BEFORE TRUNCATE ON payment_ingest
    FOR EACH STATEMENT EXECUTE FUNCTION ledger_reject_mutation();

-- ---------------------------------------------------------------------------------------------
-- payment_ingest_conflicts: durable evidence of conflicting identity reuse. Insert-only.
-- The attempted delivery is stored in full, with its own hashes, next to the hash it was compared with.
-- ---------------------------------------------------------------------------------------------
CREATE TABLE payment_ingest_conflicts (
    id                    uuid        NOT NULL,
    tenant_id             text        NOT NULL REFERENCES tenants (id),
    kind                  text        NOT NULL,
    source                text        NOT NULL,
    event_id              text        NOT NULL,
    schema_version        smallint    NOT NULL,
    payment_ref           text        NOT NULL,
    invoice_source        text,
    invoice_ref           text,
    amount_minor          bigint      NOT NULL,
    currency              text        NOT NULL,
    occurred_at           timestamptz NOT NULL,
    received_at           timestamptz NOT NULL,
    hash_version          smallint    NOT NULL,
    event_hash            bytea       NOT NULL,
    business_hash         bytea       NOT NULL,
    expected_hash         bytea       NOT NULL,
    existing_ingest_id    uuid,
    conflicting_ingest_id uuid,
    payment_id            uuid,
    created_at            timestamptz NOT NULL DEFAULT now(),

    CONSTRAINT payment_ingest_conflicts_pkey PRIMARY KEY (id),
    CONSTRAINT payment_ingest_conflicts_tenant_id_key UNIQUE (tenant_id, id),
    -- A retried identical conflicting delivery is recorded once.
    CONSTRAINT payment_ingest_conflicts_attempt_key UNIQUE (tenant_id, source, event_id, event_hash),
    CONSTRAINT payment_ingest_conflicts_existing_fk FOREIGN KEY (tenant_id, existing_ingest_id)
        REFERENCES payment_ingest (tenant_id, id),
    CONSTRAINT payment_ingest_conflicts_conflicting_fk FOREIGN KEY (tenant_id, conflicting_ingest_id)
        REFERENCES payment_ingest (tenant_id, id),
    CONSTRAINT payment_ingest_conflicts_payment_fk FOREIGN KEY (tenant_id, payment_id)
        REFERENCES payments (tenant_id, id),
    CONSTRAINT payment_ingest_conflicts_kind_valid CHECK (kind IN ('EVENT_ID_REUSED', 'PAYMENT_REF_REUSED')),
    CONSTRAINT payment_ingest_conflicts_links_by_kind CHECK (
        (kind = 'EVENT_ID_REUSED'    AND existing_ingest_id IS NOT NULL AND conflicting_ingest_id IS NULL
                                     AND event_hash <> expected_hash) OR
        (kind = 'PAYMENT_REF_REUSED' AND existing_ingest_id IS NULL AND conflicting_ingest_id IS NOT NULL
                                     AND payment_id IS NOT NULL AND business_hash <> expected_hash)),
    CONSTRAINT payment_ingest_conflicts_source_format CHECK (source ~ '^[a-z0-9][a-z0-9._-]{0,62}$'),
    CONSTRAINT payment_ingest_conflicts_event_id_format CHECK (event_id ~ '^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$'),
    CONSTRAINT payment_ingest_conflicts_payment_ref_format CHECK (payment_ref ~ '^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$'),
    CONSTRAINT payment_ingest_conflicts_invoice_ref_format CHECK (
        invoice_ref IS NULL OR invoice_ref ~ '^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$'),
    CONSTRAINT payment_ingest_conflicts_invoice_source_format CHECK (
        invoice_source IS NULL OR invoice_source ~ '^[a-z0-9][a-z0-9._-]{0,62}$'),
    CONSTRAINT payment_ingest_conflicts_invoice_source_needs_ref CHECK (invoice_source IS NULL OR invoice_ref IS NOT NULL),
    CONSTRAINT payment_ingest_conflicts_amount_positive CHECK (amount_minor > 0),
    CONSTRAINT payment_ingest_conflicts_currency_usd CHECK (currency = 'USD'),
    CONSTRAINT payment_ingest_conflicts_schema_version_supported CHECK (schema_version = 1),
    CONSTRAINT payment_ingest_conflicts_hash_version_supported CHECK (hash_version = 1),
    CONSTRAINT payment_ingest_conflicts_hashes_sha256 CHECK (
        octet_length(event_hash) = 32 AND octet_length(business_hash) = 32 AND octet_length(expected_hash) = 32)
);

CREATE INDEX payment_ingest_conflicts_payment_idx ON payment_ingest_conflicts (tenant_id, payment_id);
CREATE UNIQUE INDEX payment_ingest_conflicts_one_per_delivery
    ON payment_ingest_conflicts (tenant_id, conflicting_ingest_id) WHERE conflicting_ingest_id IS NOT NULL;

CREATE TRIGGER payment_ingest_conflicts_immutable_row
    BEFORE UPDATE OR DELETE ON payment_ingest_conflicts
    FOR EACH ROW EXECUTE FUNCTION ledger_reject_mutation();
CREATE TRIGGER payment_ingest_conflicts_immutable_truncate
    BEFORE TRUNCATE ON payment_ingest_conflicts
    FOR EACH STATEMENT EXECUTE FUNCTION ledger_reject_mutation();

-- ---------------------------------------------------------------------------------------------
-- Review queue: event-identity conflicts get their own reason.
-- ---------------------------------------------------------------------------------------------
ALTER TABLE reconciliation_exceptions DROP CONSTRAINT reconciliation_exceptions_reason_valid;
ALTER TABLE reconciliation_exceptions ADD CONSTRAINT reconciliation_exceptions_reason_valid CHECK (reason_code IN (
    'MISSING_REFERENCE', 'UNQUALIFIED_REFERENCE', 'OVERPAYMENT', 'CONFLICTING_DUPLICATE', 'EVENT_ID_CONFLICT'));
