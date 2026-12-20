-- Stage 2B: the transactional outbox (ADR-0014). Append-only: never edit this file once applied;
-- add a new version instead.
--
-- One row per notification of the v1 event contract (ADR-0013, docs/data-contracts.md):
--   invoice.created   for a newly created invoice              (invoices.id)
--   payment.received  for a newly accepted or duplicate delivery (payment_ingest.id, PROCESSED or
--                     DUPLICATE_PAYMENT); never for a conflicting delivery
-- The row is written in the same transaction as the record it announces, so the two commit or
-- roll back together. PostgreSQL remains the only authority for money: the payload is a
-- notification (ids, references, hashes), never an amount or a balance.
--
-- What V6 enforces:
--   on insert   the authoritative record exists in the same tenant (tenant-scoped foreign keys);
--               the event id is the contract's deterministic identity (recomputed here); hash,
--               recorded_at, topic and partition key equal the record; the payload is byte for byte
--               the contract's canonical encoding of the record, rebuilt here in SQL, including its
--               payload_sha256 digest (recomputed here from the canonical text, not taken from Java);
--               so a duplicate key, an unknown or missing field, a wrong JSON type, other whitespace
--               or field order, or a wrong digest can never be stored; a payment notification only
--               for an accepted or duplicate delivery; at most one notification per record; the row
--               starts PENDING, unleased, never attempted
--   on update   identity, record reference and payload are immutable; only these transitions:
--                 claim    PENDING, unleased or lease expired, due     -> leased, attempts + 1
--                 release  leased                                      -> unleased, retry later
--                 publish  leased                                      -> PUBLISHED (terminal)
--               PUBLISHED rows never change again and always carry their Kafka coordinates
--               (published_at, a partition of the 8-partition v1 topics, an offset >= 0)
--   always      no DELETE or TRUNCATE for the runtime role: a notification is never discarded
--
-- Lease tokens are fencing for well-behaved publishers (OutboxRepository's conditional updates),
-- not an authorization boundary: any session of the runtime role can issue a lifecycle-valid
-- UPDATE with SQL of its own. See ADR-0014.
--
-- Upgrade: the table starts empty. Records that already exist (written by the synchronous
-- baseline) get NO notification: none was ever emitted for them, and inventing one now would
-- fabricate history. They were reconciled synchronously; anything still pending is the business of
-- the PostgreSQL sweeper (Stage 1D, and the 2C+ recovery work), not of this table.
--
-- V2 to V5 guards are unchanged.

-- ---------------------------------------------------------------------------------------------
-- The contract's deterministic event identity (events/EventIds.java): the first 128 bits of
-- SHA-256 over the canonical text of (type, tenant_id, record_id), version nibble 8, RFC 4122
-- variant. Recomputed here so a row cannot carry a freely chosen identity.
-- ---------------------------------------------------------------------------------------------
CREATE FUNCTION ledger_event_id(p_type text, p_tenant text, p_record_id uuid) RETURNS uuid
    LANGUAGE sql IMMUTABLE STRICT AS $$
    SELECT encode(set_byte(set_byte(d, 6, (get_byte(d, 6) & 15) | 128), 8, (get_byte(d, 8) & 63) | 128), 'hex')::uuid
      FROM (SELECT substring(sha256(convert_to(
                   'ledgerflow.event-id' || E'\n' || 'v=1' || E'\n'
                || 'type=' || octet_length(p_type) || ':' || p_type || E'\n'
                || 'tenant_id=' || octet_length(p_tenant) || ':' || p_tenant || E'\n'
                || 'record_id=' || octet_length(p_record_id::text) || ':' || p_record_id::text || E'\n',
                   'UTF8')) FROM 1 FOR 16) AS d) AS digest
$$;

-- The contract's partition key (events/PartitionKeys.java): tenant/source/ref.
CREATE FUNCTION ledger_partition_key(p_tenant text, p_source text, p_ref text) RETURNS text
    LANGUAGE sql IMMUTABLE STRICT AS $$ SELECT p_tenant || '/' || p_source || '/' || p_ref $$;

-- ---------------------------------------------------------------------------------------------
-- The contract's wire form, rebuilt independently in SQL (docs/data-contracts.md). The golden
-- vectors of the contract are pinned against these functions (OutboxPayloadIT).
-- ---------------------------------------------------------------------------------------------

-- One line of canonical text (domain/common/CanonicalText.java): name=~ for null, otherwise
-- name=<UTF-8 byte length>:<value>.
CREATE FUNCTION ledger_canonical_field(p_name text, p_value text) RETURNS text
    LANGUAGE sql IMMUTABLE AS $$
    SELECT p_name || '=' || CASE WHEN p_value IS NULL THEN '~'
                                 ELSE octet_length(convert_to(p_value, 'UTF8')) || ':' || p_value END || E'\n'
$$;

-- Canonical timestamp: UTC, exactly six fractional digits.
CREATE FUNCTION ledger_event_timestamp(p_at timestamptz) RETURNS text
    LANGUAGE sql STABLE STRICT AS $$ SELECT to_char(p_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') $$;

-- A JSON string, or JSON null.
CREATE FUNCTION ledger_json_string(p_value text) RETURNS text
    LANGUAGE sql STABLE AS $$ SELECT CASE WHEN p_value IS NULL THEN 'null' ELSE to_json(p_value)::text END $$;

-- The exact Kafka value of a v1 notification (EventCodec.serialize): fixed field order, no
-- whitespace, payload_sha256 = SHA-256 of the canonical text of every other field
-- (LedgerEvent.canonicalFields). p_source/p_ref are the invoice (invoice.created) or the payment
-- (payment.received); p_transport, p_invoice_source, p_invoice_ref are payment.received only, and
-- the claim is null, unqualified (source null) or qualified exactly as stored.
CREATE FUNCTION ledger_event_payload(p_type text, p_tenant text, p_record_id uuid, p_record_hash bytea,
                                     p_recorded_at timestamptz, p_source text, p_ref text, p_transport text,
                                     p_invoice_source text, p_invoice_ref text) RETURNS bytea
    LANGUAGE plpgsql STABLE AS $$
DECLARE
    v_event_id text := ledger_event_id(p_type, p_tenant, p_record_id)::text;
    v_at       text := ledger_event_timestamp(p_recorded_at);
    v_hash     text := encode(p_record_hash, 'hex');
    v_text     text;
    v_json     text;
BEGIN
    IF p_type NOT IN ('invoice.created', 'payment.received') OR p_tenant IS NULL OR p_record_id IS NULL
       OR p_record_hash IS NULL OR p_recorded_at IS NULL OR p_source IS NULL OR p_ref IS NULL
       OR (p_type = 'invoice.created' AND num_nonnulls(p_transport, p_invoice_source, p_invoice_ref) > 0)
       OR (p_type = 'payment.received' AND (p_transport IS NULL OR (p_invoice_source IS NOT NULL AND p_invoice_ref IS NULL))) THEN
        RAISE EXCEPTION 'ledger_event_payload: not a v1 % notification', p_type USING ERRCODE = 'invalid_parameter_value';
    END IF;
    v_text := 'ledgerflow.event' || E'\n' || 'v=1' || E'\n'
           || ledger_canonical_field('type', p_type)
           || ledger_canonical_field('event_id', v_event_id)
           || ledger_canonical_field('tenant_id', p_tenant)
           || ledger_canonical_field('recorded_at', v_at)
           || ledger_canonical_field('record.id', p_record_id::text)
           || ledger_canonical_field('record.hash', v_hash);
    v_json := '{"schema_version":1,"type":' || ledger_json_string(p_type)
           || ',"event_id":' || ledger_json_string(v_event_id)
           || ',"tenant_id":' || ledger_json_string(p_tenant)
           || ',"recorded_at":' || ledger_json_string(v_at)
           || ',"record":{"id":' || ledger_json_string(p_record_id::text) || ',"hash":' || ledger_json_string(v_hash) || '}';
    IF p_type = 'invoice.created' THEN
        v_text := v_text || ledger_canonical_field('invoice.source', p_source) || ledger_canonical_field('invoice.ref', p_ref);
        v_json := v_json || ',"invoice":{"source":' || ledger_json_string(p_source)
               || ',"ref":' || ledger_json_string(p_ref) || '}';
    ELSE
        v_text := v_text || ledger_canonical_field('payment.source', p_source)
               || ledger_canonical_field('payment.ref', p_ref)
               || ledger_canonical_field('payment.transport_event_id', p_transport)
               || ledger_canonical_field('invoice.source', p_invoice_source)
               || ledger_canonical_field('invoice.ref', p_invoice_ref);
        v_json := v_json || ',"payment":{"source":' || ledger_json_string(p_source)
               || ',"ref":' || ledger_json_string(p_ref)
               || ',"transport_event_id":' || ledger_json_string(p_transport) || '}'
               || ',"invoice":' || CASE WHEN p_invoice_ref IS NULL THEN 'null'
                                        ELSE '{"source":' || ledger_json_string(p_invoice_source)
                                             || ',"ref":' || ledger_json_string(p_invoice_ref) || '}' END;
    END IF;
    v_json := v_json || ',"payload_sha256":'
           || ledger_json_string(encode(sha256(convert_to(v_text, 'UTF8')), 'hex')) || '}';
    RETURN convert_to(v_json, 'UTF8');
END;
$$;

-- ---------------------------------------------------------------------------------------------
-- The outbox
-- ---------------------------------------------------------------------------------------------
CREATE TABLE outbox (
    event_id            uuid        NOT NULL,
    tenant_id           text        NOT NULL REFERENCES tenants (id),
    event_type          text        NOT NULL,
    schema_version      smallint    NOT NULL,
    -- The authoritative record, exactly one of the two, by type.
    invoice_id          uuid,
    payment_ingest_id   uuid,
    record_hash         bytea       NOT NULL,
    recorded_at         timestamptz NOT NULL,
    topic               text        NOT NULL,
    partition_key       text        NOT NULL,
    -- The exact Kafka record value (EventCodec.serialize); the key is partition_key in UTF-8.
    payload             bytea       NOT NULL,
    created_at          timestamptz NOT NULL DEFAULT now(),
    -- Publication state.
    status              text        NOT NULL DEFAULT 'PENDING',
    attempts            integer     NOT NULL DEFAULT 0,
    next_attempt_at     timestamptz NOT NULL DEFAULT now(),
    lease_token         uuid,
    lease_expires_at    timestamptz,
    last_error          text,
    published_at        timestamptz,
    published_partition integer,
    published_offset    bigint,

    CONSTRAINT outbox_pkey PRIMARY KEY (event_id),
    CONSTRAINT outbox_invoice_key UNIQUE (tenant_id, invoice_id),
    CONSTRAINT outbox_payment_ingest_key UNIQUE (tenant_id, payment_ingest_id),
    CONSTRAINT outbox_invoice_fk FOREIGN KEY (tenant_id, invoice_id) REFERENCES invoices (tenant_id, id),
    CONSTRAINT outbox_payment_ingest_fk FOREIGN KEY (tenant_id, payment_ingest_id)
        REFERENCES payment_ingest (tenant_id, id),
    CONSTRAINT outbox_record_matches_type CHECK (
        (event_type = 'invoice.created' AND topic = 'ledger.invoice.v1'
            AND invoice_id IS NOT NULL AND payment_ingest_id IS NULL) OR
        (event_type = 'payment.received' AND topic = 'ledger.payment.v1'
            AND payment_ingest_id IS NOT NULL AND invoice_id IS NULL)),
    CONSTRAINT outbox_schema_version_supported CHECK (schema_version = 1),
    CONSTRAINT outbox_record_hash_sha256 CHECK (octet_length(record_hash) = 32),
    CONSTRAINT outbox_payload_size CHECK (octet_length(payload) BETWEEN 1 AND 4096),
    CONSTRAINT outbox_partition_key_size CHECK (octet_length(partition_key) BETWEEN 1 AND 512),
    CONSTRAINT outbox_status_valid CHECK (status IN ('PENDING', 'PUBLISHED')),
    CONSTRAINT outbox_attempts_nonnegative CHECK (attempts >= 0),
    CONSTRAINT outbox_lease_complete CHECK ((lease_token IS NULL) = (lease_expires_at IS NULL)),
    -- Explicit IS NOT NULL: a NULL inside a CHECK would make it pass.
    CONSTRAINT outbox_publication_consistent CHECK (
        (status = 'PENDING' AND published_at IS NULL AND published_partition IS NULL AND published_offset IS NULL) OR
        (status = 'PUBLISHED' AND lease_token IS NULL AND lease_expires_at IS NULL AND attempts >= 1
            AND published_at IS NOT NULL AND published_partition IS NOT NULL AND published_offset IS NOT NULL)),
    -- The v1 topics have exactly 8 partitions (LedgerTopics.PARTITIONS); a different count is a new topic
    -- generation and a new migration (ADR-0013).
    CONSTRAINT outbox_published_partition_range CHECK (published_partition IS NULL OR published_partition BETWEEN 0 AND 7),
    CONSTRAINT outbox_published_offset_valid CHECK (published_offset IS NULL OR published_offset >= 0),
    CONSTRAINT outbox_published_after_creation CHECK (published_at IS NULL OR published_at >= created_at),
    CONSTRAINT outbox_last_error_bounded CHECK (last_error IS NULL OR char_length(last_error) BETWEEN 1 AND 500)
);

COMMENT ON TABLE outbox IS
    'Transactional outbox (ADR-0014): one notification per new record, written in the record''s transaction.';
COMMENT ON COLUMN outbox.attempts IS 'Claims taken so far, including claims whose publisher crashed.';
COMMENT ON COLUMN outbox.lease_token IS 'Unique per claim; only the current holder may release or publish.';

-- Claim order: due rows first, oldest first. Only PENDING rows are ever scanned.
CREATE INDEX outbox_pending_idx ON outbox (next_attempt_at, created_at, event_id) WHERE status = 'PENDING';

-- ---------------------------------------------------------------------------------------------
-- Insert: the notification must describe its record exactly.
-- ---------------------------------------------------------------------------------------------
CREATE FUNCTION ledger_outbox_before_insert() RETURNS trigger
    LANGUAGE plpgsql AS $$
DECLARE
    v_record      record;
    v_record_id   uuid;
    v_key         text;
    v_expected    bytea;
    v_payload     jsonb;
    v_problem     text;
BEGIN
    IF NEW.status <> 'PENDING' OR NEW.attempts <> 0 OR NEW.lease_token IS NOT NULL OR NEW.lease_expires_at IS NOT NULL
       OR NEW.last_error IS NOT NULL OR NEW.created_at <> now() OR NEW.next_attempt_at <> now() THEN
        RAISE EXCEPTION 'outbox % refused: a notification starts PENDING, unleased and never attempted', NEW.event_id
            USING ERRCODE = 'check_violation', CONSTRAINT = 'outbox_starts_pending';
    END IF;

    IF NEW.event_type = 'invoice.created' THEN
        v_record_id := NEW.invoice_id;
        SELECT source, external_ref, payload_hash, created_at INTO v_record
          FROM invoices WHERE tenant_id = NEW.tenant_id AND id = NEW.invoice_id;
        IF NOT FOUND THEN
            v_problem := 'no such invoice in this tenant';
        ELSE
            v_key := ledger_partition_key(NEW.tenant_id, v_record.source, v_record.external_ref);
            IF NEW.recorded_at IS DISTINCT FROM v_record.created_at THEN
                v_problem := 'recorded_at is not invoices.created_at';
            END IF;
            v_expected := ledger_event_payload(NEW.event_type, NEW.tenant_id, v_record_id, v_record.payload_hash,
                              v_record.created_at, v_record.source, v_record.external_ref, NULL, NULL, NULL);
        END IF;
    ELSE
        v_record_id := NEW.payment_ingest_id;
        SELECT source, event_id, payment_ref, invoice_source, invoice_ref, payload_hash, received_at, status
          INTO v_record
          FROM payment_ingest WHERE tenant_id = NEW.tenant_id AND id = NEW.payment_ingest_id;
        IF NOT FOUND THEN
            v_problem := 'no such payment delivery in this tenant';
        ELSIF v_record.status NOT IN ('PROCESSED', 'DUPLICATE_PAYMENT') THEN
            v_problem := format('delivery is %s; only accepted or duplicate deliveries are announced', v_record.status);
        ELSE
            v_key := CASE WHEN v_record.invoice_source IS NOT NULL
                          THEN ledger_partition_key(NEW.tenant_id, v_record.invoice_source, v_record.invoice_ref)
                          ELSE ledger_partition_key(NEW.tenant_id, v_record.source, v_record.payment_ref) END;
            IF NEW.recorded_at IS DISTINCT FROM v_record.received_at THEN
                v_problem := 'recorded_at is not payment_ingest.received_at';
            END IF;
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
        ELSIF NEW.partition_key IS DISTINCT FROM v_key THEN
            v_problem := format('partition_key must be %s', v_key);
        ELSIF NEW.payload IS DISTINCT FROM v_expected THEN
            -- Refused whatever the difference; the rest only names it.
            BEGIN
                v_payload := convert_from(NEW.payload, 'UTF8')::jsonb;
            EXCEPTION WHEN OTHERS THEN
                v_payload := NULL;
            END;
            v_problem := CASE
                WHEN v_payload IS NULL THEN 'payload is not UTF-8 JSON'
                WHEN jsonb_typeof(v_payload) <> 'object' OR NOT v_payload ? 'payload_sha256' THEN
                    'payload is not a v1 notification object with a payload_sha256'
                WHEN v_payload -> 'payload_sha256' IS DISTINCT FROM
                     (convert_from(v_expected, 'UTF8')::jsonb -> 'payload_sha256') THEN
                    'payload_sha256 is not the digest recomputed from the record'
                WHEN v_payload = convert_from(v_expected, 'UTF8')::jsonb THEN
                    'payload is not the canonical encoding (duplicate keys, field order, whitespace or escaping)'
                ELSE 'payload fields, values or JSON types differ from the record' END;
        END IF;
    END IF;

    IF v_problem IS NOT NULL THEN
        RAISE EXCEPTION 'outbox % refused: %', NEW.event_id, v_problem
            USING ERRCODE = 'check_violation', CONSTRAINT = 'outbox_matches_record';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER outbox_matches_record
    BEFORE INSERT ON outbox
    FOR EACH ROW EXECUTE FUNCTION ledger_outbox_before_insert();

-- ---------------------------------------------------------------------------------------------
-- Update: the publication lifecycle. Times are the database's (now() = transaction start).
-- ---------------------------------------------------------------------------------------------
CREATE FUNCTION ledger_outbox_transition() RETURNS trigger
    LANGUAGE plpgsql AS $$
DECLARE
    v_problem text;
BEGIN
    IF OLD.status = 'PUBLISHED' THEN
        RAISE EXCEPTION 'outbox % is published and immutable', OLD.event_id
            USING ERRCODE = 'integrity_constraint_violation', CONSTRAINT = 'outbox_lifecycle';
    END IF;
    IF (NEW.event_id, NEW.tenant_id, NEW.event_type, NEW.schema_version, NEW.invoice_id, NEW.payment_ingest_id,
        NEW.record_hash, NEW.recorded_at, NEW.topic, NEW.partition_key, NEW.payload, NEW.created_at)
       IS DISTINCT FROM
       (OLD.event_id, OLD.tenant_id, OLD.event_type, OLD.schema_version, OLD.invoice_id, OLD.payment_ingest_id,
        OLD.record_hash, OLD.recorded_at, OLD.topic, OLD.partition_key, OLD.payload, OLD.created_at) THEN
        RAISE EXCEPTION 'outbox % identity, record and payload are immutable', OLD.event_id
            USING ERRCODE = 'integrity_constraint_violation', CONSTRAINT = 'outbox_content_immutable';
    END IF;

    IF NEW.status = 'PUBLISHED' THEN
        -- publish: only by a lease holder, counting nothing new.
        IF OLD.lease_token IS NULL THEN
            v_problem := 'publishing requires a lease';
        ELSIF NEW.attempts IS DISTINCT FROM OLD.attempts OR NEW.next_attempt_at IS DISTINCT FROM OLD.next_attempt_at
              OR NEW.published_at IS DISTINCT FROM now() THEN
            v_problem := 'publishing changes only the publication state, at the database''s time';
        END IF;
    ELSIF NEW.lease_token IS NOT NULL AND NEW.lease_token IS DISTINCT FROM OLD.lease_token THEN
        -- claim: due, not under a live lease, one more attempt, a bounded lease.
        IF OLD.lease_token IS NOT NULL AND OLD.lease_expires_at > now() THEN
            v_problem := 'the row is under a live lease';
        ELSIF OLD.next_attempt_at > now() THEN
            v_problem := 'the row is not due';
        ELSIF NEW.attempts <> OLD.attempts + 1 OR NEW.next_attempt_at <> OLD.next_attempt_at
              OR NEW.last_error IS DISTINCT FROM OLD.last_error THEN
            v_problem := 'a claim counts exactly one attempt';
        ELSIF NEW.lease_expires_at <= now() OR NEW.lease_expires_at > now() + interval '1 hour' THEN
            v_problem := 'a lease must expire within one hour';
        END IF;
    ELSIF OLD.lease_token IS NOT NULL AND NEW.lease_token IS NULL THEN
        -- release after a failed attempt: retry later, with the reason.
        IF NEW.attempts <> OLD.attempts THEN
            v_problem := 'a release counts no attempt';
        ELSIF NEW.last_error IS NULL THEN
            v_problem := 'a release records its reason';
        ELSIF NEW.next_attempt_at < now() OR NEW.next_attempt_at > now() + interval '1 hour' THEN
            v_problem := 'a retry must be scheduled within one hour';
        END IF;
    ELSE
        v_problem := 'not a claim, release or publication';
    END IF;

    IF v_problem IS NOT NULL THEN
        RAISE EXCEPTION 'outbox % transition refused: %', OLD.event_id, v_problem
            USING ERRCODE = 'integrity_constraint_violation', CONSTRAINT = 'outbox_lifecycle';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER outbox_lifecycle
    BEFORE UPDATE ON outbox
    FOR EACH ROW EXECUTE FUNCTION ledger_outbox_transition();

-- A notification is never discarded, not even by the table owner.
CREATE TRIGGER outbox_no_delete
    BEFORE DELETE ON outbox
    FOR EACH ROW EXECUTE FUNCTION ledger_reject_mutation();
CREATE TRIGGER outbox_no_truncate
    BEFORE TRUNCATE ON outbox
    FOR EACH STATEMENT EXECUTE FUNCTION ledger_reject_mutation();

-- ---------------------------------------------------------------------------------------------
-- Runtime privileges: V5's complete list plus the outbox. The runtime role may append
-- notifications and move only the publication-state columns; no DELETE, TRUNCATE or content
-- update. Replaces the V5 function so the bootstrap script re-applies the same list.
-- ---------------------------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION ledgerflow_apply_runtime_grants() RETURNS void
    LANGUAGE plpgsql AS $$
BEGIN
    REVOKE ALL ON ALL TABLES IN SCHEMA public FROM PUBLIC, ledgerflow_runtime;
    REVOKE ALL ON ALL SEQUENCES IN SCHEMA public FROM PUBLIC, ledgerflow_runtime;

    GRANT SELECT, INSERT ON tenants, invoices, payments, payment_ingest, payment_ingest_conflicts, allocations,
                            journal_transactions, journal_lines, reconciliation_exceptions, outbox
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
