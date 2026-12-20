-- Stage 2C.0: durable processing state of the Kafka reconciliation consumer (ADR-0015).
-- Append-only: never edit this file once applied; add a new version instead.
--
-- Two tables, both append-only for everyone (no UPDATE, DELETE or TRUNCATE, not even for the owner):
--
--   consumer_processed_events  one row per (consumer group, notification) whose work is COMPLETE.
--                              Written by the consumer inside the transaction that completes the work
--                              (payment.received: the reconciliation transaction itself), so marker and
--                              financial effect commit or roll back together. On insert the database
--                              checks that
--                                - the record exists in the row's tenant (tenant-scoped foreign keys);
--                                - event_id is the contract identity of (type, tenant, record) (V6
--                                  ledger_event_id), so a marker cannot carry a chosen identity;
--                                - record_hash is the record's stored payload_hash;
--                                - message_sha256 is the SHA-256 of the exact v1 wire bytes rebuilt from
--                                  the record in SQL (V6 ledger_event_payload): the marker names the
--                                  genuine notification, byte for byte, never a forged variant;
--                                - payment.received: the delivery is PROCESSED or DUPLICATE_PAYMENT (a
--                                  conflicting delivery is never processed) and its payment has been
--                                  evaluated (no longer PENDING_EVALUATION);
--                                - invoice.created: no payment of the tenant still waits
--                                  (AWAITING_INVOICE) for this invoice's reference, so an invoice
--                                  notification cannot be marked complete before its wake-up is done;
--                                - processed_at is the database's now().
--                              Scope: the key is (consumer_group, event_id). Another group (a later
--                              projector) has its own markers and never sees this group's.
--
--   consumer_quarantine        one row per permanently invalid Kafka record (contract violation, or a
--                              notification that does not match PostgreSQL): coordinates, raw key and
--                              value bytes, reason, a bounded detail and the identity the message
--                              CLAIMED (unverified, so no foreign key: it may name nothing that exists).
--                              Written in its own transaction before the offset is acknowledged.
--                              Unique per (consumer_group, topic, partition, offset), so a redelivery of
--                              the same record after a crash records nothing twice. A DIFFERENT record
--                              at stored coordinates (a recreated topic) is not this row: the consumer
--                              compares the stored bytes and refuses to acknowledge (ADR-0015).
--                              detail is a fixed diagnostic template, printable ASCII only; the raw
--                              bytes are only in record_key / record_value.
--
-- Neither table holds money. Nothing here changes V1 to V6 objects except the runtime grant list,
-- which is replaced (CREATE OR REPLACE) and re-applied, as V6 did.

-- ---------------------------------------------------------------------------------------------
-- Processed-event markers
-- ---------------------------------------------------------------------------------------------
CREATE TABLE consumer_processed_events (
    consumer_group     text        NOT NULL,
    event_id           uuid        NOT NULL,
    tenant_id          text        NOT NULL REFERENCES tenants (id),
    event_type         text        NOT NULL,
    -- The authoritative record, exactly one of the two, by type.
    invoice_id         uuid,
    payment_ingest_id  uuid,
    record_hash        bytea       NOT NULL,
    -- SHA-256 of the canonical wire bytes of the verified notification.
    message_sha256     bytea       NOT NULL,
    outcome            text        NOT NULL,
    -- Where the consumer read it (first completed delivery; a redelivery adds nothing).
    topic              text        NOT NULL,
    kafka_partition    integer     NOT NULL,
    kafka_offset       bigint      NOT NULL,
    processed_at       timestamptz NOT NULL DEFAULT now(),

    CONSTRAINT consumer_processed_events_pkey PRIMARY KEY (consumer_group, event_id),
    CONSTRAINT consumer_processed_events_invoice_key UNIQUE (consumer_group, tenant_id, invoice_id),
    CONSTRAINT consumer_processed_events_payment_ingest_key UNIQUE (consumer_group, tenant_id, payment_ingest_id),
    CONSTRAINT consumer_processed_events_invoice_fk FOREIGN KEY (tenant_id, invoice_id)
        REFERENCES invoices (tenant_id, id),
    CONSTRAINT consumer_processed_events_payment_ingest_fk FOREIGN KEY (tenant_id, payment_ingest_id)
        REFERENCES payment_ingest (tenant_id, id),
    CONSTRAINT consumer_processed_events_group_format CHECK (consumer_group ~ '^[a-z0-9][a-z0-9._-]{0,127}$'),
    CONSTRAINT consumer_processed_events_record_matches_type CHECK (
        (event_type = 'invoice.created' AND topic = 'ledger.invoice.v1'
            AND invoice_id IS NOT NULL AND payment_ingest_id IS NULL
            AND outcome = 'WAKE_COMPLETE') OR
        (event_type = 'payment.received' AND topic = 'ledger.payment.v1'
            AND payment_ingest_id IS NOT NULL AND invoice_id IS NULL
            AND outcome IN ('MATCHED', 'NEEDS_REVIEW', 'AWAITING_INVOICE', 'UNCHANGED'))),
    CONSTRAINT consumer_processed_events_record_hash_sha256 CHECK (octet_length(record_hash) = 32),
    CONSTRAINT consumer_processed_events_message_sha256 CHECK (octet_length(message_sha256) = 32),
    -- The v1 topics have exactly 8 partitions (ADR-0013); a different count is a new migration.
    CONSTRAINT consumer_processed_events_partition_range CHECK (kafka_partition BETWEEN 0 AND 7),
    CONSTRAINT consumer_processed_events_offset_valid CHECK (kafka_offset >= 0)
);

COMMENT ON TABLE consumer_processed_events IS
    'Consumer markers (ADR-0015): the work of this notification is complete for this consumer group.';

CREATE FUNCTION ledger_processed_event_before_insert() RETURNS trigger
    LANGUAGE plpgsql AS $$
DECLARE
    v_record    record;
    v_record_id uuid;
    v_expected  bytea;
    v_problem   text;
BEGIN
    IF NEW.processed_at IS DISTINCT FROM now() THEN
        v_problem := 'processed_at is the database''s time';
    ELSIF NEW.event_type = 'invoice.created' THEN
        v_record_id := NEW.invoice_id;
        SELECT source, external_ref, payload_hash, created_at INTO v_record
          FROM invoices WHERE tenant_id = NEW.tenant_id AND id = NEW.invoice_id;
        IF NOT FOUND THEN
            v_problem := 'no such invoice in this tenant';
        ELSE
            v_expected := ledger_event_payload(NEW.event_type, NEW.tenant_id, v_record_id, v_record.payload_hash,
                              v_record.created_at, v_record.source, v_record.external_ref, NULL, NULL, NULL);
            IF EXISTS (SELECT 1 FROM payments p
                        WHERE p.tenant_id = NEW.tenant_id AND p.invoice_source = v_record.source
                          AND p.invoice_ref = v_record.external_ref AND p.reconciliation_state = 'AWAITING_INVOICE') THEN
                v_problem := 'payments still wait for this invoice: its wake-up is not complete';
            END IF;
        END IF;
    ELSE
        v_record_id := NEW.payment_ingest_id;
        SELECT i.source, i.event_id, i.payment_ref, i.invoice_source, i.invoice_ref, i.payload_hash, i.received_at,
               i.status, p.reconciliation_state
          INTO v_record
          FROM payment_ingest i
          LEFT JOIN payments p ON p.tenant_id = i.tenant_id AND p.id = i.payment_id
         WHERE i.tenant_id = NEW.tenant_id AND i.id = NEW.payment_ingest_id;
        IF NOT FOUND THEN
            v_problem := 'no such payment delivery in this tenant';
        ELSIF v_record.status NOT IN ('PROCESSED', 'DUPLICATE_PAYMENT') THEN
            v_problem := format('delivery is %s; only accepted or duplicate deliveries are processed', v_record.status);
        ELSIF v_record.reconciliation_state IS DISTINCT FROM 'RECONCILED'
              AND v_record.reconciliation_state IS DISTINCT FROM 'NEEDS_REVIEW'
              AND v_record.reconciliation_state IS DISTINCT FROM 'AWAITING_INVOICE' THEN
            v_problem := 'the payment has not been evaluated';
        ELSE
            v_expected := ledger_event_payload(NEW.event_type, NEW.tenant_id, v_record_id, v_record.payload_hash,
                              v_record.received_at, v_record.source, v_record.payment_ref, v_record.event_id,
                              v_record.invoice_source, v_record.invoice_ref);
        END IF;
    END IF;

    IF v_problem IS NULL THEN
        IF NEW.event_id IS DISTINCT FROM ledger_event_id(NEW.event_type, NEW.tenant_id, v_record_id) THEN
            v_problem := 'event_id is not the derived identity';
        ELSIF NEW.record_hash IS DISTINCT FROM v_record.payload_hash THEN
            v_problem := 'record_hash is not the record''s payload_hash';
        ELSIF NEW.message_sha256 IS DISTINCT FROM sha256(v_expected) THEN
            v_problem := 'message_sha256 is not the digest of the notification rebuilt from the record';
        END IF;
    END IF;

    IF v_problem IS NOT NULL THEN
        RAISE EXCEPTION 'processed event % refused: %', NEW.event_id, v_problem
            USING ERRCODE = 'check_violation', CONSTRAINT = 'consumer_processed_events_matches_record';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER consumer_processed_events_matches_record
    BEFORE INSERT ON consumer_processed_events
    FOR EACH ROW EXECUTE FUNCTION ledger_processed_event_before_insert();
CREATE TRIGGER consumer_processed_events_immutable_row
    BEFORE UPDATE OR DELETE ON consumer_processed_events
    FOR EACH ROW EXECUTE FUNCTION ledger_reject_mutation();
CREATE TRIGGER consumer_processed_events_immutable_truncate
    BEFORE TRUNCATE ON consumer_processed_events
    FOR EACH STATEMENT EXECUTE FUNCTION ledger_reject_mutation();

-- ---------------------------------------------------------------------------------------------
-- Quarantine of permanently invalid records
-- ---------------------------------------------------------------------------------------------
CREATE TABLE consumer_quarantine (
    id                 uuid        NOT NULL DEFAULT gen_random_uuid(),
    consumer_group     text        NOT NULL,
    topic              text        NOT NULL,
    kafka_partition    integer     NOT NULL,
    kafka_offset       bigint      NOT NULL,
    -- The record exactly as received; either may be absent (null key or tombstone).
    record_key         bytea,
    record_value       bytea,
    reason             text        NOT NULL,
    -- Bounded, printable ASCII, built from fixed templates and verified identifiers; never the payload
    -- and never parser exception text (ADR-0014 logging rule, ADR-0015).
    detail             text        NOT NULL,
    -- What the message claimed, when it could be parsed that far. Unverified: no foreign key.
    claimed_event_id   uuid,
    claimed_tenant_id  text,
    quarantined_at     timestamptz NOT NULL DEFAULT now(),

    CONSTRAINT consumer_quarantine_pkey PRIMARY KEY (id),
    CONSTRAINT consumer_quarantine_coordinates_key UNIQUE (consumer_group, topic, kafka_partition, kafka_offset),
    CONSTRAINT consumer_quarantine_group_format CHECK (consumer_group ~ '^[a-z0-9][a-z0-9._-]{0,127}$'),
    CONSTRAINT consumer_quarantine_topic_format CHECK (topic ~ '^[A-Za-z0-9._-]{1,249}$'),
    CONSTRAINT consumer_quarantine_partition_valid CHECK (kafka_partition >= 0),
    CONSTRAINT consumer_quarantine_offset_valid CHECK (kafka_offset >= 0),
    -- Generous bounds (the topics accept at most 4096-byte messages); the store must never be the reason a
    -- record cannot be quarantined.
    CONSTRAINT consumer_quarantine_key_size CHECK (record_key IS NULL OR octet_length(record_key) <= 1048576),
    CONSTRAINT consumer_quarantine_value_size CHECK (record_value IS NULL OR octet_length(record_value) <= 1048576),
    CONSTRAINT consumer_quarantine_reason_valid CHECK (reason IN (
        -- the event contract (EventContractException.Reason)
        'TOO_LARGE', 'MALFORMED_JSON', 'MISSING_FIELD', 'INVALID_FIELD', 'UNKNOWN_FIELD', 'UNSUPPORTED_VERSION',
        'UNKNOWN_TYPE', 'WRONG_TOPIC_TYPE', 'IDENTITY_MISMATCH', 'KEY_MISMATCH', 'INTEGRITY_MISMATCH',
        -- verification against PostgreSQL (ADR-0013 consumer requirements)
        'RECORD_NOT_FOUND', 'RECORD_MISMATCH', 'RECORD_NOT_ELIGIBLE', 'UNEXPECTED_TOPIC')),
    CONSTRAINT consumer_quarantine_detail_bounded CHECK (char_length(detail) BETWEEN 1 AND 500),
    CONSTRAINT consumer_quarantine_detail_printable CHECK (detail ~ '^[ -~]+$'),
    -- Only ever set from a parsed (validated) notification: the TenantId format.
    CONSTRAINT consumer_quarantine_claimed_tenant_bounded CHECK (
        claimed_tenant_id IS NULL OR claimed_tenant_id ~ '^[a-z0-9][a-z0-9-]{0,62}$')
);

COMMENT ON TABLE consumer_quarantine IS
    'Permanently invalid Kafka records (ADR-0015), stored before their offset is acknowledged.';

CREATE INDEX consumer_quarantine_time_idx ON consumer_quarantine (quarantined_at, id);

CREATE FUNCTION ledger_quarantine_before_insert() RETURNS trigger
    LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.quarantined_at IS DISTINCT FROM now() THEN
        RAISE EXCEPTION 'quarantine row refused: quarantined_at is the database''s time'
            USING ERRCODE = 'check_violation', CONSTRAINT = 'consumer_quarantine_database_time';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER consumer_quarantine_database_time
    BEFORE INSERT ON consumer_quarantine
    FOR EACH ROW EXECUTE FUNCTION ledger_quarantine_before_insert();
CREATE TRIGGER consumer_quarantine_immutable_row
    BEFORE UPDATE OR DELETE ON consumer_quarantine
    FOR EACH ROW EXECUTE FUNCTION ledger_reject_mutation();
CREATE TRIGGER consumer_quarantine_immutable_truncate
    BEFORE TRUNCATE ON consumer_quarantine
    FOR EACH STATEMENT EXECUTE FUNCTION ledger_reject_mutation();

-- ---------------------------------------------------------------------------------------------
-- Runtime privileges: V6's complete list plus the two consumer tables (SELECT and INSERT only).
-- Replaces the function so the bootstrap script re-applies the same list.
-- ---------------------------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION ledgerflow_apply_runtime_grants() RETURNS void
    LANGUAGE plpgsql AS $$
BEGIN
    REVOKE ALL ON ALL TABLES IN SCHEMA public FROM PUBLIC, ledgerflow_runtime;
    REVOKE ALL ON ALL SEQUENCES IN SCHEMA public FROM PUBLIC, ledgerflow_runtime;

    GRANT SELECT, INSERT ON tenants, invoices, payments, payment_ingest, payment_ingest_conflicts, allocations,
                            journal_transactions, journal_lines, reconciliation_exceptions, outbox,
                            consumer_processed_events, consumer_quarantine
        TO ledgerflow_runtime;

    GRANT UPDATE (allocated_minor, status, version) ON invoices TO ledgerflow_runtime;
    GRANT UPDATE (unapplied_minor, status, reconciliation_state, version) ON payments TO ledgerflow_runtime;
    GRANT UPDATE (status, payment_id, journal_id, result_code) ON payment_ingest TO ledgerflow_runtime;
    GRANT UPDATE (sealed_at) ON journal_transactions TO ledgerflow_runtime;
    GRANT UPDATE (status, attempts, next_attempt_at, lease_token, lease_expires_at, last_error, published_at,
                  published_partition, published_offset) ON outbox TO ledgerflow_runtime;
END;
$$;

REVOKE ALL ON FUNCTION ledgerflow_apply_runtime_grants() FROM PUBLIC;

SELECT ledgerflow_apply_runtime_grants();
